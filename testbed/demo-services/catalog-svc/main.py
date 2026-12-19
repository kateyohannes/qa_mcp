"""Venues, events, and seat holds.

Publishing an event writes the event row and the seat inventory, then tells NATS.
A hold takes seats from that inventory and tells NATS as well. order-svc calls the hold
endpoint during checkout.
"""

import asyncio
import json
import logging
import os
import time
import uuid
from typing import Any

import nats
import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("catalog-svc")

app = FastAPI(title="catalog-svc")
DATABASE_URL = os.environ["DATABASE_URL"]
NATS_URL = os.environ.get("NATS_URL", "nats://nats:4222")


def _db() -> psycopg.Connection[tuple[Any, ...]]:
    last: Exception | None = None
    for _ in range(30):
        try:
            return psycopg.connect(DATABASE_URL)
        except psycopg.Error as exc:
            last = exc
            log.info("waiting for postgres: %s", exc)
            time.sleep(1)
    raise RuntimeError("postgres not ready") from last


def _trace(request: Request) -> str | None:
    incoming = request.headers.get("traceparent")
    if incoming and incoming.count("-") >= 2:
        return incoming.split("-")[1]
    return uuid.uuid4().hex


def _publish(subject: str, payload: dict[str, Any]) -> None:
    body = json.dumps(payload).encode()

    async def _once() -> None:
        nc = await nats.connect(NATS_URL)
        try:
            await nc.publish(subject, body)
            await nc.flush(timeout=2)
        finally:
            await nc.drain()

    asyncio.run(_once())


class VenueIn(BaseModel):
    name: str
    city: str


class VenuePatch(BaseModel):
    name: str | None = None
    city: str | None = None


class EventIn(BaseModel):
    venue_id: int
    name: str
    capacity: int
    price_cents: int = 0


class EventPatch(BaseModel):
    name: str | None = None
    status: str | None = None
    price_cents: int | None = None


class HoldIn(BaseModel):
    customer_id: int
    qty: int


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/venues", status_code=201)
def create_venue(body: VenueIn, request: Request) -> JSONResponse:
    if not body.name.strip() or not body.city.strip():
        return JSONResponse({"detail": "name and city are required"}, status_code=422)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO venues (name, city, trace_id) VALUES (%s, %s, %s) RETURNING id",
                (body.name.strip(), body.city.strip(), _trace(request)),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        raise RuntimeError("insert did not return a venue")
    return JSONResponse(
        {"id": int(row[0]), "name": body.name.strip(), "city": body.city.strip()},
        status_code=201,
    )


@app.get("/venues/{venue_id}")
def get_venue(venue_id: int) -> JSONResponse:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, name, city FROM venues WHERE id = %s", (venue_id,))
            row = cur.fetchone()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": int(row[0]), "name": row[1], "city": row[2]})


@app.patch("/venues/{venue_id}")
def update_venue(venue_id: int, body: VenuePatch, request: Request) -> JSONResponse:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE venues SET name = COALESCE(%s, name), city = COALESCE(%s, city), "
                "trace_id = %s WHERE id = %s RETURNING id, name, city",
                (
                    body.name.strip() if body.name else None,
                    body.city.strip() if body.city else None,
                    _trace(request),
                    venue_id,
                ),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": int(row[0]), "name": row[1], "city": row[2]})


@app.delete("/venues/{venue_id}")
def delete_venue(venue_id: int, request: Request) -> JSONResponse:
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM events WHERE venue_id = %s", (venue_id,))
            if cur.fetchone() is not None:
                return JSONResponse({"detail": "venue still has events"}, status_code=409)
            cur.execute("UPDATE venues SET trace_id = %s WHERE id = %s", (trace, venue_id))
            cur.execute("DELETE FROM venues WHERE id = %s RETURNING id", (venue_id,))
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": venue_id, "deleted": True})


@app.post("/events", status_code=201)
def create_event(body: EventIn, request: Request) -> JSONResponse:
    if body.capacity < 1 or body.price_cents < 0 or not body.name.strip():
        return JSONResponse({"detail": "name, capacity >= 1, and price are required"}, status_code=422)
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM venues WHERE id = %s", (body.venue_id,))
            if cur.fetchone() is None:
                return JSONResponse({"detail": "venue not found"}, status_code=404)
            cur.execute(
                "INSERT INTO events (venue_id, name, price_cents, capacity, status, trace_id) "
                "VALUES (%s, %s, %s, %s, 'on_sale', %s) RETURNING id",
                (body.venue_id, body.name.strip(), body.price_cents, body.capacity, trace),
            )
            created = cur.fetchone()
            if created is None:
                raise RuntimeError("insert did not return an event")
            event_id = int(created[0])
            cur.execute(
                "INSERT INTO seats (event_id, available, trace_id) VALUES (%s, %s, %s) "
                "ON CONFLICT (event_id) DO UPDATE SET available = EXCLUDED.available, trace_id = EXCLUDED.trace_id",
                (event_id, body.capacity, trace),
            )
        conn.commit()
    _publish(
        "catalog.event.published",
        {"event_id": event_id, "venue_id": body.venue_id, "capacity": body.capacity, "trace_id": trace},
    )
    return JSONResponse(
        {
            "id": event_id,
            "venue_id": body.venue_id,
            "name": body.name.strip(),
            "capacity": body.capacity,
            "price_cents": body.price_cents,
            "status": "on_sale",
        },
        status_code=201,
    )


@app.get("/events/{event_id}")
def get_event(event_id: int) -> JSONResponse:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT e.id, e.venue_id, e.name, e.status, e.price_cents, e.capacity, s.available "
                "FROM events e LEFT JOIN seats s ON s.event_id = e.id WHERE e.id = %s",
                (event_id,),
            )
            row = cur.fetchone()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse(
        {
            "id": int(row[0]),
            "venue_id": int(row[1]),
            "name": row[2],
            "status": row[3],
            "price_cents": int(row[4]),
            "capacity": int(row[5]),
            "available": None if row[6] is None else int(row[6]),
        }
    )


@app.patch("/events/{event_id}")
def update_event(event_id: int, body: EventPatch, request: Request) -> JSONResponse:
    if body.status is not None and body.status not in {"draft", "on_sale", "closed"}:
        return JSONResponse({"detail": "status must be draft, on_sale, or closed"}, status_code=422)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE events SET name = COALESCE(%s, name), status = COALESCE(%s, status), "
                "price_cents = COALESCE(%s, price_cents), trace_id = %s WHERE id = %s "
                "RETURNING id, venue_id, name, status, price_cents, capacity",
                (
                    body.name.strip() if body.name else None,
                    body.status,
                    body.price_cents,
                    _trace(request),
                    event_id,
                ),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse(
        {
            "id": int(row[0]),
            "venue_id": int(row[1]),
            "name": row[2],
            "status": row[3],
            "price_cents": int(row[4]),
            "capacity": int(row[5]),
        }
    )


@app.post("/events/{event_id}/holds", status_code=201)
def create_hold(event_id: int, body: HoldIn, request: Request) -> JSONResponse:
    if body.qty < 1:
        return JSONResponse({"detail": "qty must be at least 1"}, status_code=422)
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status, price_cents FROM events WHERE id = %s", (event_id,))
            event = cur.fetchone()
            if event is None:
                return JSONResponse({"detail": "event not found"}, status_code=404)
            if event[0] != "on_sale":
                return JSONResponse({"detail": "event is not on sale"}, status_code=409)
            cur.execute("SELECT available FROM seats WHERE event_id = %s FOR UPDATE", (event_id,))
            seat = cur.fetchone()
            if seat is None or int(seat[0]) < body.qty:
                return JSONResponse({"detail": "sold out"}, status_code=409)
            cur.execute(
                "INSERT INTO holds (event_id, customer_id, qty, trace_id) "
                "VALUES (%s, %s, %s, %s) RETURNING id",
                (event_id, body.customer_id, body.qty, trace),
            )
            created = cur.fetchone()
            if created is None:
                raise RuntimeError("insert did not return a hold")
            hold_id = int(created[0])
            cur.execute(
                "UPDATE seats SET available = available - %s, trace_id = %s WHERE event_id = %s",
                (body.qty, trace, event_id),
            )
        conn.commit()
    price = int(event[1])
    _publish(
        "catalog.hold.created",
        {"hold_id": hold_id, "event_id": event_id, "customer_id": body.customer_id, "qty": body.qty, "trace_id": trace},
    )
    return JSONResponse(
        {"id": hold_id, "event_id": event_id, "qty": body.qty, "price_cents": price, "status": "active"},
        status_code=201,
    )


@app.delete("/holds/{hold_id}")
def release_hold(hold_id: int, request: Request) -> JSONResponse:
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT event_id, qty, status FROM holds WHERE id = %s FOR UPDATE",
                (hold_id,),
            )
            row = cur.fetchone()
            if row is None:
                return JSONResponse({"detail": "not found"}, status_code=404)
            if row[2] == "released":
                return JSONResponse({"id": hold_id, "status": "released"})
            cur.execute(
                "UPDATE holds SET status = 'released', trace_id = %s WHERE id = %s",
                (trace, hold_id),
            )
            cur.execute(
                "UPDATE seats SET available = available + %s, trace_id = %s WHERE event_id = %s",
                (int(row[1]), trace, int(row[0])),
            )
        conn.commit()
    return JSONResponse({"id": hold_id, "status": "released"})
