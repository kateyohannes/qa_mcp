"""Customer accounts. Other services call this before they sell anything."""

import logging
import os
import time
import uuid
from typing import Any

import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("account-svc")

app = FastAPI(title="account-svc")
DATABASE_URL = os.environ["DATABASE_URL"]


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


class CustomerIn(BaseModel):
    email: str
    name: str


class CustomerPatch(BaseModel):
    name: str | None = None
    status: str | None = None


class AddressIn(BaseModel):
    line1: str
    city: str


def _customer(row: tuple[Any, ...]) -> dict[str, Any]:
    return {"id": int(row[0]), "email": row[1], "name": row[2], "status": row[3]}


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/customers", status_code=201)
def create_customer(body: CustomerIn, request: Request) -> JSONResponse:
    if "@" not in body.email or not body.name.strip():
        return JSONResponse({"detail": "email and name are required"}, status_code=422)
    try:
        with _db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO customers (email, name, trace_id) VALUES (%s, %s, %s) RETURNING id, email, name, status",
                    (body.email.strip().lower(), body.name.strip(), _trace(request)),
                )
                row = cur.fetchone()
            conn.commit()
    except psycopg.errors.UniqueViolation:
        return JSONResponse({"detail": "email already registered"}, status_code=409)
    if row is None:
        raise RuntimeError("insert did not return a customer")
    return JSONResponse(_customer(row), status_code=201)


@app.get("/customers")
def list_customers() -> dict[str, Any]:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, email, name, status FROM customers ORDER BY id DESC LIMIT 50")
            rows = cur.fetchall()
    return {"customers": [_customer(row) for row in rows]}


@app.get("/customers/{customer_id}")
def get_customer(customer_id: int) -> JSONResponse:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, email, name, status FROM customers WHERE id = %s",
                (customer_id,),
            )
            row = cur.fetchone()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse(_customer(row))


@app.patch("/customers/{customer_id}")
def update_customer(customer_id: int, body: CustomerPatch, request: Request) -> JSONResponse:
    if body.status is not None and body.status not in {"active", "disabled"}:
        return JSONResponse({"detail": "status must be active or disabled"}, status_code=422)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE customers SET name = COALESCE(%s, name), status = COALESCE(%s, status), "
                "trace_id = %s WHERE id = %s RETURNING id, email, name, status",
                (body.name.strip() if body.name else None, body.status, _trace(request), customer_id),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse(_customer(row))


@app.delete("/customers/{customer_id}")
def delete_customer(customer_id: int, request: Request) -> JSONResponse:
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE addresses SET trace_id = %s WHERE customer_id = %s",
                (trace, customer_id),
            )
            cur.execute("DELETE FROM addresses WHERE customer_id = %s", (customer_id,))
            cur.execute("UPDATE customers SET trace_id = %s WHERE id = %s", (trace, customer_id))
            cur.execute("DELETE FROM customers WHERE id = %s RETURNING id", (customer_id,))
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": customer_id, "deleted": True})


@app.post("/customers/{customer_id}/addresses", status_code=201)
def create_address(customer_id: int, body: AddressIn, request: Request) -> JSONResponse:
    if not body.line1.strip() or not body.city.strip():
        return JSONResponse({"detail": "line1 and city are required"}, status_code=422)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM customers WHERE id = %s", (customer_id,))
            if cur.fetchone() is None:
                return JSONResponse({"detail": "customer not found"}, status_code=404)
            cur.execute(
                "INSERT INTO addresses (customer_id, line1, city, trace_id) "
                "VALUES (%s, %s, %s, %s) RETURNING id",
                (customer_id, body.line1.strip(), body.city.strip(), _trace(request)),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        raise RuntimeError("insert did not return an address")
    return JSONResponse(
        {"id": int(row[0]), "customer_id": customer_id, "line1": body.line1.strip(), "city": body.city.strip()},
        status_code=201,
    )


@app.get("/customers/{customer_id}/addresses")
def list_addresses(customer_id: int) -> JSONResponse:
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM customers WHERE id = %s", (customer_id,))
            if cur.fetchone() is None:
                return JSONResponse({"detail": "customer not found"}, status_code=404)
            cur.execute(
                "SELECT id, line1, city FROM addresses WHERE customer_id = %s ORDER BY id",
                (customer_id,),
            )
            rows = cur.fetchall()
    return JSONResponse(
        {"addresses": [{"id": int(row[0]), "line1": row[1], "city": row[2]} for row in rows]}
    )


@app.delete("/addresses/{address_id}")
def delete_address(address_id: int, request: Request) -> JSONResponse:
    trace = _trace(request)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE addresses SET trace_id = %s WHERE id = %s", (trace, address_id))
            cur.execute("DELETE FROM addresses WHERE id = %s RETURNING id", (address_id,))
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": address_id, "deleted": True})
