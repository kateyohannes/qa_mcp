"""Demo notification service (Phase 9 journeys).

Consumes order.created (group notification-svc), writes an in_app notification row, and
publishes notification.sent. Bug switches let the journey tests prove each hop is checked:

  BUG_NOTIF_NO_CONSUME=1   never consumes            → consume hop times out, children skipped
  BUG_NOTIF_WRONG_DATA=1   writes event_id + 1       → notifications INSERT check fails
  BUG_NOTIF_NO_PUBLISH=1   writes but never publishes → notification.sent hop times out
  BUG_NOTIF_SLOW_MS=N      waits N ms before handling → consume hop times out when N > within
"""

import json
import logging
import os
import threading
import time
from typing import Any

import psycopg
from fastapi import FastAPI
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
log = logging.getLogger("notification-svc")

app = FastAPI(title="notification-svc")

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]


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


@app.on_event("startup")
def start_consumer() -> None:
    if _flag("BUG_NOTIF_NO_CONSUME"):
        log.error("BUG_NOTIF_NO_CONSUME set; not consuming order.created")
        return
    threading.Thread(target=_supervise, name="consumer", daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
