"""Debezium change events from Kafka. A table APP.ORDERS maps to <prefix>.APP.ORDERS."""

import asyncio
import json
from datetime import datetime
from typing import Any

from aiokafka import AIOKafkaConsumer

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.debezium import parse_debezium
from qa_mcp.watchers.ring import Ring


def cdc_topic(prefix: str, table: str) -> str:
    if "." in table:
        schema, name = table.split(".", 1)
    else:
        schema, name = "public", table
    return f"{prefix}.{schema}.{name}"


class CdcWatcher:
    """Reads Debezium envelopes. `accept` is the in-process path used by tests."""

    def __init__(
        self,
        name: str,
        brokers: str,
        *,
        prefix: str = "cdc",
        trace_column: str | None = None,
    ) -> None:
        self.name = name
        self.brokers = brokers
        self.prefix = prefix
        self.trace_column = trace_column
        self.ring = Ring()
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task[None] | None = None

    def accept(self, message: dict[str, Any]) -> ChangeEvent:
        event = parse_debezium(message, source=self.name)
        body = message["payload"] if isinstance(message.get("payload"), dict) else message
        origin = body.get("source") if isinstance(body, dict) else None
        schema = "public"
        table = event.entity
        if isinstance(origin, dict):
            schema = str(origin.get("schema") or schema)
            table = str(origin.get("table") or table)
        event.entity = f"{schema}.{table}"
        if self.trace_column and isinstance(event.after, dict):
            trace = event.after.get(self.trace_column)
            if trace is not None:
                event.trace_id = str(trace)
        self.ring.append(event)
        return event

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> Cursor:
        topics = [cdc_topic(self.prefix, item) for item in entities]
        if self.brokers and self._consumer is None:
            self._consumer = AIOKafkaConsumer(
                *topics,
                bootstrap_servers=self.brokers,
                group_id=f"qa-mcp-cdc-{self.name}",
                auto_offset_reset="latest",
                enable_auto_commit=False,
            )
            await self._consumer.start()
            self._task = asyncio.create_task(self._loop())
        return Cursor(
            watcher=self.name,
            position={"seq": self.ring.seq, "topics": topics},
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        return [event for event in self.ring.since(start) if event.ts <= until]

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            self._task = None
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None

    async def _loop(self) -> None:
        consumer = self._consumer
        if consumer is None:
            return
        try:
            async for record in consumer:
                payload = record.value
                if isinstance(payload, bytes):
                    payload = json.loads(payload.decode("utf-8"))
                if isinstance(payload, dict):
                    self.accept(payload)
        except asyncio.CancelledError:
            return
