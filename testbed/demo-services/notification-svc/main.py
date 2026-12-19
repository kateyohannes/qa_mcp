"""Demo notification service (Phase 9 journeys).

Consumes order.created (group notification-svc), writes an in_app notification row, and
publishes notification.sent. Bug switches let the journey tests prove each hop is checked:

  BUG_NOTIF_NO_CONSUME=1   never consumes            → consume hop times out, children skipped
  BUG_NOTIF_WRONG_DATA=1   writes event_id + 1       → notifications INSERT check fails
  BUG_NOTIF_NO_PUBLISH=1   writes but never publishes → notification.sent hop times out
  BUG_NOTIF_SLOW_MS=N      waits N ms before handling → consume hop times out when N > within
"""

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from typing import Any

import nats
import psycopg
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from kafka import KafkaConsumer, KafkaProducer
from pydantic import BaseModel
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("notification-svc")

app = FastAPI(title="notification-svc")

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
NATS_URL = os.environ.get("NATS_URL", "nats://nats:4222")


def _flag(name: str) -> bool:
    return os.environ.get(name, "0") == "1"


def _slow_ms() -> int:
    try:
        return int(os.environ.get("BUG_NOTIF_SLOW_MS", "0"))
    except ValueError:
        return 0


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
                group_id="notification-svc",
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


def _producer() -> KafkaProducer:
    last: Exception | None = None
    for _ in range(10):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP, api_version_auto_timeout_ms=2000
            )
        except KafkaError as exc:
            last = exc
            time.sleep(0.5)
    raise RuntimeError("kafka producer not ready") from last


def _traceparent(headers: list[tuple[str, bytes]] | None) -> bytes | None:
    for key, value in headers or []:
        if key == "traceparent" and value:
            return value
    return None


def _handle(raw: bytes, headers: list[tuple[str, bytes]] | None, producer: KafkaProducer) -> None:
    delay = _slow_ms()
    if delay:
        time.sleep(delay / 1000)
    event = json.loads(raw)
    order_id = int(event["id"])
    event_id = int(event["event_id"])
    if _flag("BUG_NOTIF_WRONG_DATA"):
        event_id += 1
    traceparent = _traceparent(headers)
    trace_id = traceparent.decode().split("-")[1] if traceparent else None
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO notifications (order_id, event_id, channel, trace_id) "
                "VALUES (%s, %s, 'in_app', %s)",
                (order_id, event_id, trace_id),
            )
        conn.commit()
    if _flag("BUG_NOTIF_NO_PUBLISH"):
        log.error("BUG_NOTIF_NO_PUBLISH set; not publishing notification.sent for %s", order_id)
        return
    sent_headers = [("traceparent", traceparent)] if traceparent else None
    producer.send(
        "notification.sent",
        value=json.dumps({"order_id": order_id, "channel": "in_app"}).encode(),
        headers=sent_headers,
    )
    producer.flush(timeout=5)
    log.info("notified order %s", order_id)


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


def _record(order_id: int, event_id: int, channel: str, trace_id: str | None) -> int:
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO notifications (order_id, event_id, channel, trace_id) "
                "VALUES (%s, %s, %s, %s) RETURNING id",
                (order_id, event_id, channel, trace_id),
            )
            created = cur.fetchone()
            if created is None:
                raise RuntimeError("insert did not return a notification")
            notification_id = int(created[0])
            cur.execute(
                "INSERT INTO delivery_attempts (notification_id, channel, trace_id) VALUES (%s, %s, %s)",
                (notification_id, channel, trace_id),
            )
        conn.commit()
    return notification_id


def _on_bus(subject: str, raw: bytes) -> None:
    body = json.loads(raw)
    order_id = int(body["order_id"])
    event_id = int(body.get("event_id") or 0)
    channel = "email" if subject == "payments.refunded" else "in_app"
    _record(order_id, event_id, channel, body.get("trace_id"))
    log.info("recorded %s for order %s", subject, order_id)


async def _listen() -> None:
    nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1)

    async def handler(msg: Any) -> None:
        try:
            _on_bus(msg.subject, msg.data)
        except (json.JSONDecodeError, KeyError, ValueError, psycopg.Error, OSError) as exc:
            log.error("nats %s failed: %s", msg.subject, exc)

    await nc.subscribe("orders.cancelled", cb=handler)
    await nc.subscribe("payments.refunded", cb=handler)
    while True:
        await asyncio.sleep(3600)


def _nats_loop() -> None:
    while True:
        try:
            asyncio.run(_listen())
        except Exception:
            log.exception("nats listener stopped; restarting")
            time.sleep(1)


@app.on_event("startup")
def start_consumer() -> None:
    threading.Thread(target=_nats_loop, name="nats", daemon=True).start()
    if _flag("BUG_NOTIF_NO_CONSUME"):
        log.error("BUG_NOTIF_NO_CONSUME set; not consuming order.created")
        return
    threading.Thread(target=_supervise, name="consumer", daemon=True).start()


class NotificationIn(BaseModel):
    order_id: int
    event_id: int
    channel: str = "email"


class NotificationPatch(BaseModel):
    channel: str


def _trace(request: Request) -> str | None:
    incoming = request.headers.get("traceparent")
    if incoming and incoming.count("-") >= 2:
        return incoming.split("-")[1]
    return uuid.uuid4().hex


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/notifications")
def list_notifications() -> dict[str, Any]:
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, order_id, event_id, channel FROM notifications ORDER BY id DESC LIMIT 50"
            )
            rows = cur.fetchall()
    return {
        "notifications": [
            {"id": int(row[0]), "order_id": int(row[1]), "event_id": int(row[2]), "channel": row[3]}
            for row in rows
        ]
    }


@app.post("/notifications", status_code=201)
def create_notification(body: NotificationIn, request: Request) -> JSONResponse:
    if body.channel not in {"email", "sms", "in_app"}:
        return JSONResponse({"detail": "channel must be email, sms, or in_app"}, status_code=422)
    trace = _trace(request)
    notification_id = _record(body.order_id, body.event_id, body.channel, trace)

    async def _once() -> None:
        nc = await nats.connect(NATS_URL)
        try:
            await nc.publish(
                "notifications.requested",
                json.dumps(
                    {"notification_id": notification_id, "order_id": body.order_id, "channel": body.channel}
                ).encode(),
            )
            await nc.flush(timeout=2)
        finally:
            await nc.drain()

    asyncio.run(_once())
    return JSONResponse(
        {"id": notification_id, "order_id": body.order_id, "channel": body.channel, "status": "sent"},
        status_code=201,
    )


@app.patch("/notifications/{notification_id}")
def update_notification(notification_id: int, body: NotificationPatch, request: Request) -> JSONResponse:
    if body.channel not in {"email", "sms", "in_app"}:
        return JSONResponse({"detail": "channel must be email, sms, or in_app"}, status_code=422)
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE notifications SET channel = %s, trace_id = %s WHERE id = %s "
                "RETURNING id, order_id, event_id, channel",
                (body.channel, _trace(request), notification_id),
            )
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse(
        {"id": int(row[0]), "order_id": int(row[1]), "event_id": int(row[2]), "channel": row[3]}
    )


@app.delete("/notifications/{notification_id}")
def delete_notification(notification_id: int, request: Request) -> JSONResponse:
    trace = _trace(request)
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE delivery_attempts SET trace_id = %s WHERE notification_id = %s",
                (trace, notification_id),
            )
            cur.execute("DELETE FROM delivery_attempts WHERE notification_id = %s", (notification_id,))
            cur.execute("UPDATE notifications SET trace_id = %s WHERE id = %s", (trace, notification_id))
            cur.execute("DELETE FROM notifications WHERE id = %s RETURNING id", (notification_id,))
            row = cur.fetchone()
        conn.commit()
    if row is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    return JSONResponse({"id": notification_id, "deleted": True})
