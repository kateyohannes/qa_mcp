"""HTTP entrypoints and durable workers for the ticket commerce testbed."""

import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID, uuid4

import httpx
import nats
import psycopg
from domain import COMMON, DDL, PRICE, ROUTES, Event, Purchase, enqueue, handle
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from nats.js.api import ConsumerConfig
from nats.js.errors import NotFoundError
from pydantic import BaseModel, ValidationError

ROLE = os.environ["ROLE"]
DSN = f"postgresql://{ROLE}@postgres/{ROLE}"
log = logging.getLogger("commerce")


async def relay(js):
    """Publish only committed events. A crash after PubAck may replay the same event ID."""
    while True:
        try:
            async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
                while True:
                    async with db.transaction():
                        row = await (
                            await db.execute(
                                "SELECT event_id,subject,body FROM outbox "
                                "WHERE published_seq IS NULL "
                                "ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED"
                            )
                        ).fetchone()
                        if row:
                            eid, subject, body = row
                            ack = await js.publish(
                                "ticket." + subject,
                                json.dumps(body).encode(),
                                headers={"Nats-Msg-Id": str(eid)},
                            )
                            await db.execute(
                                "UPDATE outbox SET published_seq=%s WHERE event_id=%s",
                                (ack.seq, eid),
                            )
                    if not row:
                        await asyncio.sleep(0.08)
        except Exception:
            log.exception("outbox retry")
            await asyncio.sleep(0.5)


async def consume(sub, js):
    while True:
        try:
            try:
                (msg,) = await sub.fetch(1, timeout=2)
            except nats.errors.TimeoutError:
                continue
            attempts = msg.metadata.num_delivered
            try:
                event = Event.model_validate_json(msg.data)
                async with await psycopg.AsyncConnection.connect(DSN) as db:
                    await handle(db, ROLE, msg.subject.split(".")[1], event, attempts)
            except Exception as exc:
                if attempts < 4 and not isinstance(exc, ValidationError):
                    log.exception("retry %s", msg.subject)
                    await msg.nak(delay=0.25 * attempts)
                    continue
                await js.publish(
                    f"dead.{ROLE}",
                    json.dumps(
                        {
                            "subject": msg.subject,
                            "seq": msg.metadata.sequence.stream,
                            "error": type(exc).__name__,
                            "attempts": attempts,
                        }
                    ).encode(),
                    headers={"Nats-Msg-Id": f"dead-{ROLE}-{msg.metadata.sequence.stream}"},
                )
                await msg.term()
            else:
                await msg.ack_sync()
        except Exception:
            log.exception("consumer reconnect")
            await asyncio.sleep(0.5)


@asynccontextmanager
async def lifespan(app):
    async with await psycopg.AsyncConnection.connect(DSN) as db:
        await db.execute(COMMON + DDL[ROLE])
    tasks = []
    nc = None
    if ROLE != "identity":
        nc = await nats.connect("nats://bus:4222", max_reconnect_attempts=-1)
        js = nc.jetstream()
        for stream, subject in [("TICKETS", "ticket.*"), ("DEAD", "dead.*")]:
            try:
                await js.stream_info(stream)
            except NotFoundError:
                await js.add_stream(name=stream, subjects=[subject], max_age=86400)
        for subject in ROUTES[ROLE]:
            durable = f"{ROLE}_{subject}" if subject != "*" else "audit_all"
            sub = await js.pull_subscribe(
                "ticket." + subject,
                stream="TICKETS",
                durable=durable,
                config=ConsumerConfig(durable_name=durable, ack_wait=5),
            )
            tasks.append(asyncio.create_task(consume(sub, js)))
        if ROLE in {"orders", "inventory", "wallet", "ledger", "tickets"}:
            tasks.append(asyncio.create_task(relay(js)))
    app.state.tasks, app.state.nc = tasks, nc
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if nc:
            await nc.close()


app = FastAPI(title=ROLE, lifespan=lifespan)


@app.get("/ready")
async def ready():
    if any(task.done() for task in app.state.tasks) or (
        app.state.nc and not app.state.nc.is_connected
    ):
        raise HTTPException(503)
    async with await psycopg.AsyncConnection.connect(DSN) as db:
        await db.execute("SELECT 1")
    return {"service": ROLE}


class Login(BaseModel):
    api_key: str


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


async def customer(authorization: str = Header(default="")):
    async with httpx.AsyncClient(timeout=3) as client:
        try:
            res = await client.get(
                "http://identity:8000/me", headers={"Authorization": authorization}
            )
        except httpx.HTTPError as exc:
            raise HTTPException(503, "identity unavailable") from exc
    if res.status_code != 200:
        raise HTTPException(401 if res.status_code == 401 else 503)
    return res.json()["user_id"]


if ROLE == "identity":

    @app.post("/sessions", status_code=201)
    async def login(body: Login):
        if not secrets.compare_digest(body.api_key.encode(), os.environ["CUSTOMER_KEY"].encode()):
            raise HTTPException(401)
        token = secrets.token_urlsafe(32)
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            await db.execute(
                "INSERT INTO sessions VALUES (%s,'buyer',now()+interval '30 minutes')",
                (digest(token),),
            )
        return {"token": token}

    @app.get("/me")
    async def me(authorization: str = Header(default="")):
        if not authorization.startswith("Bearer "):
            raise HTTPException(401)
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            row = await (
                await db.execute(
                    "SELECT user_id FROM sessions WHERE digest=%s AND expires>now()",
                    (digest(authorization[7:]),),
                )
            ).fetchone()
        if not row:
            raise HTTPException(401)
        return {"user_id": row[0]}

    @app.delete("/sessions", status_code=204)
    async def logout(authorization: str = Header(default="")):
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            await db.execute(
                "DELETE FROM sessions WHERE digest=%s",
                (digest(authorization.removeprefix("Bearer ")),),
            )
        return Response(status_code=204)


if ROLE == "orders":

    @app.post("/orders", status_code=202)
    async def buy(
        body: Purchase,
        request: Request,
        response: Response,
        user: Annotated[str, Depends(customer)],
    ):
        parent = request.headers.get("traceparent", "").split("-")
        trace = (
            parent[1]
            if len(parent) == 4 and re.fullmatch("[0-9a-f]{32}", parent[1])
            else uuid4().hex
        )
        cents = PRICE * body.qty
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            inserted = await db.execute(
                "INSERT INTO orders(id,user_id,qty,cents,trace_id) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING",
                (body.order_id, user, body.qty, cents, trace),
            )
            if not inserted.rowcount:
                old = await (
                    await db.execute("SELECT user_id,qty FROM orders WHERE id=%s", (body.order_id,))
                ).fetchone()
                if old != (user, body.qty):
                    raise HTTPException(409, "order ID already used for a different purchase")
                response.status_code = 200
            else:
                await enqueue(
                    db,
                    "placed",
                    Event(
                        **body.model_dump(),
                        event_id=uuid4(),
                        trace_id=trace,
                        user_id=user,
                        cents=cents,
                    ),
                )
        return {"order_id": body.order_id, "cents": cents, "created": bool(inserted.rowcount)}

    @app.get("/orders/{oid}")
    async def get_order(oid: UUID, user: Annotated[str, Depends(customer)]):
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            row = await (
                await db.execute(
                    "SELECT state,reason,qty,cents FROM orders WHERE id=%s AND user_id=%s",
                    (oid, user),
                )
            ).fetchone()
        if not row:
            raise HTTPException(404)
        return dict(zip(("state", "reason", "qty", "cents"), row, strict=True))
