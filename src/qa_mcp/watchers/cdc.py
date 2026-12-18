"""Debezium change events from Kafka. A table APP.ORDERS maps to <prefix>.APP.ORDERS.

Design (fixes from the 2026-12-17 end-to-end review):
- manual partition assignment, no consumer group, so several qa-mcp instances never split partitions
- every arm adds its tables' topics; earlier topics keep their read position
- a topic that already exists at arm time is read from its end, and the end offsets are the
  cursor floors (nothing published before arm can match)
- a topic that doesn't exist yet (Debezium creates topics on the first change) is picked up by
  a metadata refresh and read from offset 0
"""

import asyncio
import json
from datetime import datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.debezium import parse_debezium
from qa_mcp.watchers.health import PROBE_TIMEOUT_S, Health, Probe, supervise
from qa_mcp.watchers.kafka_meta import topic_partitions
from qa_mcp.watchers.ring import Ring

_REFRESH_S = 1.0


TABLE_CASES = ("as_is", "upper", "lower")


def cdc_topic(
    prefix: str, table: str, *, default_schema: str = "public", table_case: str = "as_is"
) -> str:
    """Debezium's topic for a table: <prefix>.<schema>.<table>. A bare table name gets
    `default_schema` (Postgres `public`, MySQL the database, Oracle the owner); `table_case`
    upper-cases names for Oracle, whose topics are like cdc.APP.ORDERS."""
    if "." in table:
        schema, name = table.split(".", 1)
    else:
        schema, name = default_schema, table
    if table_case == "upper":
        schema, name = schema.upper(), name.upper()
    elif table_case == "lower":
        schema, name = schema.lower(), name.lower()
    return f"{prefix}.{schema}.{name}"


class CdcWatcher:
    """Reads Debezium envelopes. `accept` is also the in-process path used by unit tests."""

    def __init__(
        self,
        name: str,
        brokers: str,
        *,
        prefix: str = "cdc",
        trace_column: str | None = None,
        default_schema: str = "public",
        table_case: str = "as_is",
    ) -> None:
        if table_case not in TABLE_CASES:
            raise ValueError(f"cdc table_case must be one of {TABLE_CASES}, not {table_case!r}")
        self.name = name
        self.brokers = brokers
        self.prefix = prefix
        self.default_schema = default_schema
        self.table_case = table_case
        self.trace_column = trace_column
        self.ring = Ring()
        self.health = Health(f"cdc:{name}")
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self._topics: set[str] = set()
        self._next: dict[TopicPartition, int] = {}
        self._waiting: set[str] = set()
        self._stop = asyncio.Event()

    def accept(
        self,
        message: dict[str, Any],
        *,
        topic: str | None = None,
        partition: int | None = None,
        offset: int | None = None,
    ) -> ChangeEvent:
        event = parse_debezium(message, source=self.name)
        body = message["payload"] if isinstance(message.get("payload"), dict) else message
        origin = body.get("source") if isinstance(body, dict) else None
        schema = self.default_schema
        table = event.entity
        if isinstance(origin, dict):
            # Postgres/Oracle events name the schema; MySQL events name the database (`db`).
            schema = str(origin.get("schema") or origin.get("db") or schema)
            table = str(origin.get("table") or table)
        event.entity = f"{schema}.{table}"
        if self.trace_column and isinstance(event.after, dict):
            trace = event.after.get(self.trace_column)
            if trace is not None:
                event.trace_id = str(trace)
        raw = dict(event.raw or {})
        if topic is not None:
            raw["topic"] = topic
        if partition is not None:
            raw["partition"] = partition
        if offset is not None:
            raw["offset"] = offset
        event.raw = raw
        return self.ring.append(event)

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> Cursor:
        topics = sorted(
            {
                cdc_topic(
                    self.prefix,
                    item,
                    default_schema=self.default_schema,
                    table_case=self.table_case,
                )
                for item in entities
            }
        )
        floors: dict[str, int] = {}
        if self.brokers:
            async with self._lock:
                await self._ensure_consumer()
                floors = await self._add_topics(set(topics))
        return Cursor(
            watcher=self.name,
            position={"seq": self.ring.seq, "topics": topics, "floors": floors},
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        topics = set(_strings(cursor.position.get("topics")))
        floors = cursor.position.get("floors")
        floor_map = floors if isinstance(floors, dict) else {}
        found: list[ChangeEvent] = []
        for event in self.ring.since(start):
            raw = event.raw or {}
            # Events read from Kafka are bounded by offset floors (Debezium ts_ms is DB time,
            # which may be skewed from this host); in-process events use the clock.
            if "offset" not in raw and event.ts > until:
                continue
            topic = raw.get("topic")
            if topics and isinstance(topic, str) and topic not in topics:
                continue
            offset = raw.get("offset")
            floor = floor_map.get(f"{topic}:{raw.get('partition')}")
            if isinstance(offset, int) and isinstance(floor, int) and offset < floor:
                continue
            found.append(event)
        return found

    async def close(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        self._topics.clear()
        self._next.clear()
        self._waiting.clear()

    async def _ensure_consumer(self) -> None:
        if self._consumer is not None:
            return
        if self._task is not None and not self._task.done():
            raise RuntimeError(
                f"cdc watcher {self.name} is reconnecting ({self.health.last_error})"
            )
        self._stop = asyncio.Event()
        await self._connect()
        self._task = asyncio.create_task(
            supervise(self.health, self._run, self._stop, reset=self._reset),
            name=f"cdc-{self.name}",
        )

    async def _connect(self) -> None:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.brokers,
            group_id=None,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            metadata_max_age_ms=1000,
        )
        try:
            await consumer.start()
        except Exception:
            try:
                await consumer.stop()
            except Exception:
                pass
            raise
        self._consumer = consumer
        if self._next:
            self._reassign()

    async def _run(self) -> None:
        if self._consumer is None:
            async with self._lock:
                if self._consumer is None:
                    await self._connect()
        # Partitions resume at their tracked next offset (manual assignment): no gap.
        self.health.up(lost=False)
        await self._loop()

    async def _reset(self) -> None:
        async with self._lock:
            consumer = self._consumer
            self._consumer = None
            if consumer is not None:
                await consumer.stop()

    async def _add_topics(self, topics: set[str]) -> dict[str, int]:
        """Assign the partitions of new topics. Returns end-offset floors for existing ones."""
        consumer = self._consumer
        assert consumer is not None
        new = topics - self._topics
        self._topics |= topics
        floors: dict[str, int] = {}
        if new:
            known = await topic_partitions(consumer)
            fresh: list[TopicPartition] = []
            for topic in sorted(new):
                partitions = known.get(topic)
                if not partitions:
                    self._waiting.add(topic)
                    continue
                for partition in sorted(partitions):
                    fresh.append(TopicPartition(topic, partition))
            if fresh:
                ends = await consumer.end_offsets(fresh)
                for tp in fresh:
                    self._next[tp] = int(ends[tp])
                self._reassign()
        for tp, position in self._next.items():
            if tp.topic in topics:
                floors[f"{tp.topic}:{tp.partition}"] = position
        return floors

    def _reassign(self) -> None:
        consumer = self._consumer
        assert consumer is not None
        consumer.assign(list(self._next))
        for tp, position in self._next.items():
            consumer.seek(tp, position)

    async def _pick_up_new_topics(self) -> None:
        consumer = self._consumer
        if consumer is None or not self._waiting:
            return
        known = await topic_partitions(consumer)
        appeared = {topic for topic in self._waiting if known.get(topic)}
        if not appeared:
            return
        for topic in appeared:
            for partition in known[topic]:
                self._next[TopicPartition(topic, partition)] = 0
        self._waiting -= appeared
        self._reassign()

    async def _loop(self) -> None:
        last_refresh = 0.0
        loop = asyncio.get_running_loop()
        probe = Probe()
        while not self._stop.is_set():
            consumer = self._consumer
            if consumer is None:
                raise RuntimeError("cdc consumer is gone")
            if probe.due():
                try:
                    async with self._lock:
                        await asyncio.wait_for(consumer.topics(), PROBE_TIMEOUT_S)
                except Exception as exc:
                    # Offsets are tracked: mark the outage (checks report infra), no gap.
                    self.health.down(exc if str(exc) else "kafka did not answer")
                else:
                    if self.health.state != "running":
                        self.health.up(lost=False)
            if not self._next:
                await asyncio.sleep(0.1)
            async with self._lock:
                if self._waiting and loop.time() - last_refresh >= _REFRESH_S:
                    last_refresh = loop.time()
                    try:
                        await self._pick_up_new_topics()
                    except Exception as exc:
                        self.health.note(exc)
                if not self._next:
                    continue
                batches = await consumer.getmany(timeout_ms=200, max_records=200)
            for tp, records in batches.items():
                for record in records:
                    self._next[tp] = int(record.offset) + 1
                    payload = record.value
                    if isinstance(payload, bytes):
                        try:
                            payload = json.loads(payload.decode("utf-8"))
                        except ValueError:
                            continue
                    if isinstance(payload, dict):
                        try:
                            self.accept(
                                payload,
                                topic=tp.topic,
                                partition=tp.partition,
                                offset=int(record.offset),
                            )
                        except (ValueError, KeyError):
                            continue


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]
