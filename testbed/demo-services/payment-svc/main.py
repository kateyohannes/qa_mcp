"""Demo payment service. Consumes order.created unless a bug switch says otherwise."""

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from typing import Any

import httpx
import nats
import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from kafka import KafkaConsumer, KafkaProducer
from pydantic import BaseModel
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger("payment-svc")

app = FastAPI(title="payment-svc")

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
NATS_URL = os.environ.get("NATS_URL", "nats://nats:4222")
NOTIFICATION_URL = os.environ.get("NOTIFICATION_URL", "http://notification-svc:8000")


def _flag(name: str) -> bool:
    return os.environ.get(name, "0") == "1"


def _connect_db() -> psycopg.Connection[tuple[Any, ...]]:
    last: Exception | None = None
    for _ in range(30):
        try:
            return psycopg.connect(DATABASE_URL)
        except psycopg.Error as exc:
            last = exc
            time.sleep(1)
    raise RuntimeError("postgres not ready") from last


def _consumer() -> KafkaConsumer:
    last: Exception | None = None
    for _ in range(30):
        try:
            return KafkaConsumer(
                "order.created",
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="payment-svc",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                consumer_timeout_ms=1000,
                session_timeout_ms=6000,
                heartbeat_interval_ms=2000,
            )
        except KafkaError as exc:
            last = exc
            log.info("waiting for kafka: %s", exc)
            time.sleep(1)
    raise RuntimeError("kafka not ready") from last


def _trace_id(headers: list[tuple[str, bytes]] | None) -> str | None:
    for key, value in headers or []:
        if key == "traceparent" and value:
            parts = value.decode().split("-")
            if len(parts) >= 3:
                return parts[1]
    return None


def _producer() -> KafkaProducer:
    last: Exception | None = None
    for _ in range(10):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                api_version_auto_timeout_ms=2000,
            )
        except KafkaError as exc:
            last = exc
            log.info("waiting for kafka producer: %s", exc)
            time.sleep(0.5)
    raise RuntimeError("kafka producer not ready") from last


def _publish(producer: KafkaProducer, topic: str, payload: bytes) -> None:
    producer.send(topic, value=payload)
    producer.flush(timeout=5)


def _handle(raw: bytes, headers: list[tuple[str, bytes]] | None, producer: KafkaProducer) -> None:
    event = json.loads(raw)
    order_id = int(event["id"])
    trace_id = _trace_id(headers)
    if _flag("BUG_DLQ"):
        _publish(producer, "order.dlq", raw)
        log.info("sent order %s to order.dlq", order_id)
        return
    # Kafka redelivers when the offset is not committed. The row is committed before
    # the offset, so a second delivery must not insert another payment.
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO payments (order_id, status, trace_id) "
                "SELECT %s, 'paid', %s "
                "WHERE NOT EXISTS (SELECT 1 FROM payments WHERE order_id = %s)",
                (order_id, trace_id, order_id),
            )
            inserted = cur.rowcount == 1
        conn.commit()
    if not inserted:
        log.info("order %s already paid; continuing side effects", order_id)
    _mysql_insert(order_id)
    _rabbit_ack(order_id)
    _publish(
        producer,
        "payment.completed",
        json.dumps({"order_id": order_id, "status": "paid"}).encode(),
    )
    log.info("paid order %s", order_id)


_mysql: Any = None
_rabbit: Any = None


def _mysql_connection() -> Any:
    global _mysql
    from urllib.parse import unquote, urlsplit

    import pymysql

    if _mysql is not None:
        try:
            _mysql.ping(reconnect=True)
            return _mysql
        except pymysql.Error:
            _mysql = None
    parsed = urlsplit(os.environ["MYSQL_URL"])
    _mysql = pymysql.connect(
        host=parsed.hostname or "mysql",
        port=parsed.port or 3306,
        user=unquote(parsed.username or "root"),
        password=unquote(parsed.password or ""),
        database=parsed.path.strip("/"),
        autocommit=True,
    )
    return _mysql


def _mysql_insert(order_id: int) -> None:
    if not os.environ.get("MYSQL_URL") or _flag("BUG_NO_MYSQL_INSERT"):
        if _flag("BUG_NO_MYSQL_INSERT"):
            log.error("BUG_NO_MYSQL_INSERT set; skipping mysql payments insert")
        return
    connection = _mysql_connection()
    with connection.cursor() as cursor:
        cursor.execute(
            "CREATE TABLE IF NOT EXISTS payments ("
            "id INT PRIMARY KEY AUTO_INCREMENT, order_id INT, status VARCHAR(16))"
        )
        cursor.execute("SELECT 1 FROM payments WHERE order_id = %s", (order_id,))
        if cursor.fetchone() is None:
            cursor.execute(
                "INSERT INTO payments (order_id, status) VALUES (%s, 'paid')",
                (order_id,),
            )


def _rabbit_reset() -> None:
    global _rabbit
    connection = _rabbit
    _rabbit = None
    if connection is not None:
        try:
            connection.close()
        except Exception:
            log.info("rabbit connection already closed")


def _rabbit_channel() -> Any:
    global _rabbit
    import pika

    if _rabbit is None or _rabbit.is_closed:
        _rabbit = pika.BlockingConnection(pika.URLParameters(os.environ["RABBIT_URL"]))
    return _rabbit.channel()


def _rabbit_ack(order_id: int) -> None:
    if not os.environ.get("RABBIT_URL"):
        return
    import pika

    last: Exception | None = None
    for _ in range(2):
        try:
            channel = _rabbit_channel()
            channel.queue_declare(queue="payments")
            channel.basic_publish(
                exchange="",
                routing_key="payments",
                body=json.dumps({"order_id": order_id}).encode(),
            )
            if _flag("BUG_NO_RABBIT_ACK"):
                log.error("BUG_NO_RABBIT_ACK set; payments message left unacked")
                return
            delivered = channel.basic_get("payments", auto_ack=False)
            if delivered[0] is not None:
                channel.basic_ack(delivered[0].delivery_tag)
            return
        except (pika.exceptions.AMQPError, OSError) as exc:
            last = exc
            log.info("rabbit ack failed, reconnecting: %s", exc)
            _rabbit_reset()
    raise RuntimeError(f"rabbit ack failed for order {order_id}") from last


def _loop() -> None:
    consumer = _consumer()
    producer = _producer()
    while True:
        try:
            records = consumer.poll(timeout_ms=1000)
        except KafkaError as exc:
            log.info("kafka poll failed: %s", exc)
            time.sleep(1)
            continue
        handled = False
        for batch in records.values():
            for record in batch:
                try:
                    _handle(record.value, record.headers, producer)
                    handled = True
                except KafkaError as exc:
                    log.error("kafka publish failed: %s", exc)
                    producer.close()
                    producer = _producer()
                except (json.JSONDecodeError, KeyError, ValueError, psycopg.Error, OSError) as exc:
                    log.error("failed to handle order.created: %s", exc)
        if handled:
            try:
                consumer.commit()
            except KafkaError as exc:
                log.error("kafka commit failed: %s", exc)


def _supervise() -> None:
    while True:
        try:
            _loop()
        except Exception:
            log.exception("consumer stopped; restarting")
            time.sleep(1)


@app.on_event("startup")
def start_consumer() -> None:
    if _flag("BUG_PAYMENT_NO_CONSUME"):
        log.error("BUG_PAYMENT_NO_CONSUME set; not consuming order.created")
        return
    threading.Thread(target=_supervise, name="consumer", daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


class PaymentIn(BaseModel):
    order_id: int
    amount_cents: int
    event_id: int = 0


class RefundIn(BaseModel):
    payment_id: int
    amount_cents: int


def _trace(request: Request) -> tuple[str, str | None]:
    incoming = request.headers.get("traceparent")
    if not incoming:
        trace_id = uuid.uuid4().hex
        incoming = f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"
    parts = incoming.split("-")
    return incoming, parts[1] if len(parts) >= 3 else None


def _publish_nats(subject: str, payload: dict[str, Any]) -> None:
    body = json.dumps(payload).encode()

    async def _once() -> None:
        nc = await nats.connect(NATS_URL)
        try:
            await nc.publish(subject, body)
            await nc.flush(timeout=2)
        finally:
            await nc.drain()

    asyncio.run(_once())


@app.get("/payments")
def list_payments() -> dict[str, Any]:
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, order_id, status FROM payments ORDER BY id DESC LIMIT 50")
            rows = cur.fetchall()
    return {
        "payments": [
            {"id": int(row[0]), "order_id": int(row[1]), "status": row[2]} for row in rows
        ]
    }


@app.get("/payments/{payment_id}")
def get_payment(payment_id: int) -> JSONResponse:
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, order_id, status FROM payments WHERE id = %s", (payment_id,))
            row = cur.fetchone()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": int(row[0]), "order_id": int(row[1]), "status": row[2]})


@app.post("/payments", status_code=201)
def capture_payment(body: PaymentIn, request: Request) -> JSONResponse:
    """Record a payment and a ledger line, then ask notification-svc to deliver a receipt."""
    if body.amount_cents < 1:
        return JSONResponse({"detail": "amount_cents must be at least 1"}, status_code=422)
    traceparent, trace_id = _trace(request)
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM orders WHERE id = %s", (body.order_id,))
            if cur.fetchone() is None:
                return JSONResponse({"detail": "order not found"}, status_code=404)
            cur.execute(
                "INSERT INTO payments (order_id, status, trace_id) VALUES (%s, 'paid', %s) RETURNING id",
                (body.order_id, trace_id),
            )
            created = cur.fetchone()
            if created is None:
                raise RuntimeError("insert did not return a payment")
            payment_id = int(created[0])
            cur.execute(
                "INSERT INTO ledger_entries (payment_id, order_id, amount_cents, kind, trace_id) "
                "VALUES (%s, %s, %s, 'capture', %s)",
                (payment_id, body.order_id, body.amount_cents, trace_id),
            )
        conn.commit()
    _publish_nats(
        "payments.captured",
        {"payment_id": payment_id, "order_id": body.order_id, "amount_cents": body.amount_cents, "trace_id": trace_id},
    )
    receipt: dict[str, Any] | None = None
    try:
        response = httpx.post(
            f"{NOTIFICATION_URL}/notifications",
            timeout=3.0,
            headers={"traceparent": traceparent},
            json={"order_id": body.order_id, "event_id": body.event_id, "channel": "email"},
        )
        if response.status_code == 201:
            receipt = response.json()
    except httpx.HTTPError as exc:
        log.info("notification-svc did not take the receipt: %s", exc)
    return JSONResponse(
        {"id": payment_id, "order_id": body.order_id, "status": "paid", "receipt": receipt},
        status_code=201,
    )


@app.post("/refunds", status_code=201)
def refund_payment(body: RefundIn, request: Request) -> JSONResponse:
    """Write a refund, mark the payment refunded, and publish payments.refunded."""
    if body.amount_cents < 1:
        return JSONResponse({"detail": "amount_cents must be at least 1"}, status_code=422)
    _, trace_id = _trace(request)
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT p.order_id, p.status, o.event_id FROM payments p "
                "JOIN orders o ON o.id = p.order_id WHERE p.id = %s FOR UPDATE",
                (body.payment_id,),
            )
            payment = cur.fetchone()
            if payment is None:
                return JSONResponse({"detail": "payment not found"}, status_code=404)
            if payment[1] == "refunded":
                return JSONResponse({"detail": "already refunded"}, status_code=409)
            cur.execute(
                "INSERT INTO refunds (payment_id, amount_cents, trace_id) VALUES (%s, %s, %s) RETURNING id",
                (body.payment_id, body.amount_cents, trace_id),
            )
            created = cur.fetchone()
            cur.execute(
                "UPDATE payments SET status = 'refunded', trace_id = %s WHERE id = %s",
                (trace_id, body.payment_id),
            )
            cur.execute(
                "INSERT INTO ledger_entries (payment_id, order_id, amount_cents, kind, trace_id) "
                "VALUES (%s, %s, %s, 'refund', %s)",
                (body.payment_id, int(payment[0]), body.amount_cents, trace_id),
            )
        conn.commit()
    if created is None:
        raise RuntimeError("insert did not return a refund")
    refund_id = int(created[0])
    _publish_nats(
        "payments.refunded",
        {
            "refund_id": refund_id,
            "payment_id": body.payment_id,
            "order_id": int(payment[0]),
            "event_id": int(payment[2]),
            "amount_cents": body.amount_cents,
            "trace_id": trace_id,
        },
    )
    return JSONResponse(
        {"id": refund_id, "payment_id": body.payment_id, "status": "refunded"},
        status_code=201,
    )
