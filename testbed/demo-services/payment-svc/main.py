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
                enable_auto_commit=True,
                consumer_timeout_ms=1000,
            )
        except KafkaError as exc:
            last = exc
            log.info("waiting for kafka: %s", exc)
            time.sleep(1)
    raise RuntimeError("kafka not ready") from last


def _handle(raw: bytes) -> None:
    event = json.loads(raw)
    order_id = int(event["id"])
    if _flag("BUG_DLQ"):
        producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
        producer.send("order.dlq", value=raw)
        producer.flush(timeout=5)
        producer.close()
        log.info("sent order %s to order.dlq", order_id)
        return
    with _connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO payments (order_id, status) VALUES (%s, 'paid')",
                (order_id,),
            )
        conn.commit()
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    producer.send(
        "payment.completed",
        value=json.dumps({"order_id": order_id, "status": "paid"}).encode(),
    )
    producer.flush(timeout=5)
    producer.close()
    log.info("paid order %s", order_id)


def _loop() -> None:
    consumer = _consumer()
    while True:
        try:
            records = consumer.poll(timeout_ms=1000)
        except KafkaError as exc:
            log.info("kafka poll failed: %s", exc)
            time.sleep(1)
            continue
        for batch in records.values():
            for record in batch:
                try:
                    _handle(record.value)
                except (json.JSONDecodeError, KeyError, ValueError, psycopg.Error) as exc:
                    log.error("failed to handle order.created: %s", exc)


@app.on_event("startup")
def start_consumer() -> None:
    if _flag("BUG_PAYMENT_NO_CONSUME"):
        log.error("BUG_PAYMENT_NO_CONSUME set; not consuming order.created")
        return
    threading.Thread(target=_loop, name="consumer", daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}
