"""Demo order service. Bug switches are environment variables."""

import logging
import os
import threading
import time
import uuid
from typing import Any

import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from kafka import KafkaProducer
from kafka.errors import KafkaError
from pydantic import BaseModel
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from redis import Redis
from redis.exceptions import RedisError

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("order-svc")

app = FastAPI(title="order-svc")

DATABASE_URL = os.environ["DATABASE_URL"]
MONGO_URL = os.environ["MONGO_URL"]
REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]


def _flag(name: str) -> bool:
    return os.environ.get(name, "0") == "1"


def _slow_ms() -> int:
    raw = os.environ.get("BUG_SLOW_MS", "0")
    try:
        return max(0, int(raw))
    except ValueError:
        return 0


class LoginOut(BaseModel):
    access_token: str


class OrderIn(BaseModel):
    event_id: int
    qty: int


_idempotency: dict[str, int] = {}
_idempotency_lock = threading.Lock()
_owners: dict[int, str] = {}
_owners_lock = threading.Lock()


class OrderOut(BaseModel):
    id: int
    status: str


def _retry(label: str, fn: Any, attempts: int = 30) -> Any:
    last: Exception | None = None
    for _ in range(attempts):
        try:
            return fn()
        except (psycopg.Error, PyMongoError, RedisError, KafkaError, OSError) as exc:
            last = exc
            log.info("waiting for %s: %s", label, exc)
            time.sleep(1)
    raise RuntimeError(f"{label} not ready") from last


def _db() -> psycopg.Connection[tuple[Any, ...]]:
    return _retry("postgres", lambda: psycopg.connect(DATABASE_URL))


def _mongo() -> MongoClient[dict[str, Any]]:
    def connect() -> MongoClient[dict[str, Any]]:
        client: MongoClient[dict[str, Any]] = MongoClient(MONGO_URL, serverSelectionTimeoutMS=1000)
        client.admin.command("ping")
        return client

    return _retry("mongo", connect)


def _redis() -> Redis:
    def connect() -> Redis:
        client = Redis.from_url(REDIS_URL, socket_connect_timeout=1)
        client.ping()
        return client

    return _retry("redis", connect)


_producer_lock = threading.Lock()
_shared_producer: KafkaProducer | None = None


def _producer() -> KafkaProducer:
    global _shared_producer
    with _producer_lock:
        if _shared_producer is not None:
            return _shared_producer
        _shared_producer = _retry(
            "kafka",
            lambda: KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                api_version_auto_timeout_ms=2000,
            ),
        )
        return _shared_producer


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/auth/login", response_model=LoginOut)
async def login(request: Request) -> LoginOut:
    username = "demo"
    if request.headers.get("content-type", "").startswith("application/json"):
        try:
            payload = await request.json()
        except Exception:
            payload = None
        if isinstance(payload, dict) and payload.get("username"):
            username = str(payload["username"])
    token = "demo-token" if username == "demo" else f"user-{username}"
    return LoginOut(access_token=token)


def _token(request: Request) -> str:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header.split(" ", 1)[1].strip()
    return ""


def _traceparent(request: Request) -> str:
    incoming = request.headers.get("traceparent")
    if incoming:
        return incoming
    trace_id = uuid.uuid4().hex
    span_id = uuid.uuid4().hex[:16]
    return f"00-{trace_id}-{span_id}-01"


@app.post(
    "/orders",
    response_model=OrderOut,
    status_code=201,
    responses={
        400: {"description": "malformed body"},
        409: {"description": "sold out"},
        422: {"description": "qty must be at least 1"},
    },
)
def create_order(body: OrderIn, request: Request) -> OrderOut | JSONResponse:
    # The negative-qty bug has to be visible to Schemathesis, so qty is not
    # rejected by the schema. A non-positive qty is still a 422 when the bug is off.
    if _flag("BUG_500_ON_NEGATIVE_QTY") and body.qty < 0:
        return JSONResponse({"detail": "quantity fault"}, status_code=500)
    if body.qty < 1:
        return JSONResponse({"detail": "qty must be at least 1"}, status_code=422)
    delay = _slow_ms()
    if delay:
        time.sleep(delay / 1000)

    traceparent = _traceparent(request)
    trace_id = traceparent.split("-")[1] if traceparent.count("-") >= 2 else None
    idempotency_key = request.headers.get("idempotency-key")
    if idempotency_key:
        with _idempotency_lock:
            seen = _idempotency.get(idempotency_key)
        if seen is not None:
            return OrderOut(id=seen, status="created")
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT available FROM seats WHERE event_id = %s FOR UPDATE",
                (body.event_id,),
            )
            seat = cur.fetchone()
            if seat is None or int(seat[0]) < body.qty:
                return JSONResponse({"detail": "sold out"}, status_code=409)
            cur.execute(
                "INSERT INTO orders (event_id, qty, status, trace_id) "
                "VALUES (%s, %s, 'created', %s) RETURNING id",
                (body.event_id, body.qty, trace_id),
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("insert did not return an id")
            order_id = int(row[0])
            owner = _token(request) or "demo-token"
            with _owners_lock:
                _owners[order_id] = owner
            cur.execute(
                "UPDATE seats SET available = available - %s, trace_id = %s WHERE event_id = %s",
                (body.qty, trace_id, body.event_id),
            )
        conn.commit()
    if idempotency_key:
        with _idempotency_lock:
            _idempotency[idempotency_key] = order_id

    if not _flag("BUG_NO_REDIS_DECR"):
        _redis().decrby(f"event:{body.event_id}:available", body.qty)

    _mongo()["audit"]["logs"].insert_one(
        {
            "order_id": order_id,
            "event_id": body.event_id,
            "qty": body.qty,
            "op": "insert",
            "trace_id": trace_id,
        }
    )
    payload = f'{{"id":{order_id},"event_id":{body.event_id},"qty":{body.qty}}}'.encode()
    producer = _producer()
    producer.send(
        "order.created",
        value=payload,
        headers=[("traceparent", traceparent.encode())],
    )
    producer.flush(timeout=5)

    if _flag("BUG_ERROR_LOG"):
        log.error("ERROR order %s trace_id=%s processed with injected failure", order_id, trace_id)

    if _flag("BUG_WRONG_SCHEMA"):
        return JSONResponse({"order_id": order_id, "status": "created"}, status_code=201)
    return OrderOut(id=order_id, status="created")


@app.get(
    "/orders/{order_id}",
    response_model=OrderOut,
    responses={
        401: {"description": "unauthorized"},
        403: {"description": "forbidden"},
        404: {"description": "not found"},
    },
)
def get_order(order_id: int, request: Request) -> OrderOut | JSONResponse:
    token = _token(request)
    if not token:
        return JSONResponse({"detail": "unauthorized"}, status_code=401)
    with _db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, status FROM orders WHERE id = %s", (order_id,))
            row = cur.fetchone()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    with _owners_lock:
        owner = _owners.get(order_id, "demo-token")
    if owner != token and not _flag("BUG_IDOR"):
        return JSONResponse({"detail": "forbidden"}, status_code=403)
    return OrderOut(id=int(row[0]), status=str(row[1]))
