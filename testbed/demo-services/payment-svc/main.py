"""Demo payment service. Consumes order.created unless a bug switch says otherwise."""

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
log = logging.getLogger("payment-svc")

app = FastAPI(title="payment-svc")

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]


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
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO payments (order_id, status, trace_id) VALUES (%s, 'paid', %s)",
                (order_id, trace_id),
            )
        conn.commit()
    _publish(
        producer,
        "payment.completed",
        json.dumps({"order_id": order_id, "status": "paid"}).encode(),
    )
    log.info("paid order %s", order_id)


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
                except (json.JSONDecodeError, KeyError, ValueError, psycopg.Error) as exc:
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
