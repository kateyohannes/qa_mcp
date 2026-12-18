"""Kafka watcher. Its consumer group is only for qa-mcp and is closed on shutdown.

It subscribes only to topics that exist: aiokafka asks the broker to auto-create every topic it
subscribes to, and a test tool must not create topics (a guessed dead-letter name, a typo) in the
system under test. A topic that doesn't exist yet is checked about once a second and, once it
appears, read from its first offset (everything in it was written after arm).
"""

import asyncio
import json
import uuid
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import PROBE_TIMEOUT_S, Health, Probe, supervise
from qa_mcp.watchers.kafka_meta import topic_partitions
from qa_mcp.watchers.ring import Ring


def is_consumed(committed_offset: int | None, message_offset: int) -> bool:
    """A group has consumed a message when its committed offset is past that message."""
    return committed_offset is not None and committed_offset > message_offset


class KafkaWatcher:
    def __init__(self, name: str, brokers: str) -> None:
        self.name = name
        self.brokers = brokers
        self.group_id = f"qa-mcp-{uuid.uuid4().hex[:8]}"
        self.ring = Ring()
        self.health = Health(f"kafka:{name}")
        self._topics: set[str] = set()
        self._consumer: AIOKafkaConsumer | None = None
        self._admin: AIOKafkaAdminClient | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._lock = asyncio.Lock()
        # Next offset to read per partition. A rebuilt consumer seeks here, so a reconnect or
        # a re-arm with more topics does not skip messages published in between.
        self._next: dict[TopicPartition, int] = {}
        # Armed topics not on the cluster yet, and those that appeared after arm (read from 0).
        self._missing: set[str] = set()
        self._appeared: set[str] = set()

    def missing_topics(self) -> set[str]:
        return set(self._missing)

    async def start(self) -> None:
        return None

    async def arm(self, entities: list[str]) -> Cursor:
        topics = set(entities)
        await self._ensure(topics)
        assert self._consumer is not None
        assignment = await self._wait_assignment() if self._subscribed() else set()
        ends = await self._consumer.end_offsets(list(assignment))
        offsets = {f"{tp.topic}:{tp.partition}": int(ends[tp]) for tp in ends}
        return Cursor(
            watcher=self.name,
            position={"seq": self.ring.seq, "entities": entities, "offsets": offsets},
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        entities = set(_strings(cursor.position.get("entities")))
        seq = position_int(cursor.position, "seq")
        floors = _offsets(cursor.position.get("offsets"))
        found: list[ChangeEvent] = []
        for event in self.ring.since(seq):
            if event.ts > until:
                continue
            if entities and event.entity not in entities:
                continue
            floor = floors.get((event.entity, int(_raw(event, "partition"))))
            offset = int(_raw(event, "offset"))
            if floor is not None and offset < floor:
                continue
            found.append(event)
        return found

    async def committed(self, group: str) -> dict[tuple[str, int], int]:
        found, _ = await self.committed_checked(group)
        return found

    async def committed_checked(self, group: str) -> tuple[dict[tuple[str, int], int], str | None]:
        """Committed offsets of `group`, plus the error text when they could not be read.
        An error means "unknown", never "not consumed"."""
        if self._admin is None:
            return {}, "kafka admin client is not connected"
        try:
            found = await self._admin.list_consumer_group_offsets(group)
        except Exception as exc:
            self.health.note(exc)
            return {}, f"could not read committed offsets of group {group}: {exc}"
        return {(tp.topic, tp.partition): int(meta.offset) for tp, meta in found.items()}, None

    async def close(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        await self._teardown()

    async def _teardown(self) -> None:
        consumer, admin = self._consumer, self._admin
        self._consumer = None
        self._admin = None
        if consumer is not None:
            try:
                await consumer.stop()
            except Exception as exc:
                self.health.note(exc)
        if admin is not None:
            try:
                await admin.close()
            except Exception as exc:
                self.health.note(exc)

    async def _ensure(self, topics: set[str]) -> None:
        async with self._lock:
            await self._ensure_locked(topics)

    async def _ensure_locked(self, topics: set[str]) -> None:
        if self._consumer is not None and topics <= self._topics:
            return
        # Keep every topic armed so far: a step with a journey and plain kafka expectations
        # arms twice, and the second arm must not drop the journey's topics.
        wanted = self._topics | set(topics)
        if self._task is not None:
            self._stop.set()
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        await self._teardown()
        self._stop = asyncio.Event()
        self._topics = wanted
        await self._connect()
        self._task = asyncio.create_task(
            supervise(self.health, self._run, self._stop, reset=self._reset),
            name=f"kafka-{self.name}",
        )

    async def _connect(self) -> None:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            client_id=self.group_id,
            enable_auto_commit=False,
            auto_offset_reset="latest",
        )
        admin = AIOKafkaAdminClient(bootstrap_servers=self.brokers, client_id=self.group_id)
        try:
            await consumer.start()
            known = await topic_partitions(consumer)
            self._missing = {topic for topic in self._topics if not known.get(topic)}
            if self._subscribed():
                consumer.subscribe(self._subscribed(), listener=_Resume(self, consumer))
            await admin.start()
        except Exception:
            await _quiet_stop(consumer, admin)
            raise
        self._consumer = consumer
        self._admin = admin

    async def _run(self) -> None:
        if self._consumer is None:
            async with self._lock:
                if self._consumer is None:
                    await self._connect()
        # Offsets are tracked per partition and the new consumer seeks to them: no gap.
        self.health.up(lost=False)
        await self._loop()

    async def _reset(self) -> None:
        async with self._lock:
            await self._teardown()

    def _subscribed(self) -> list[str]:
        return sorted(self._topics - self._missing)

    async def _refresh_missing(self, consumer: AIOKafkaConsumer) -> None:
        """Subscribe to armed topics that have appeared since (no auto-creation)."""
        known = await topic_partitions(consumer)
        appeared = {topic for topic in self._missing if known.get(topic)}
        if not appeared:
            return
        self._missing -= appeared
        self._appeared |= appeared
        consumer.subscribe(self._subscribed(), listener=_Resume(self, consumer))

    async def _wait_assignment(self) -> set[TopicPartition]:
        assert self._consumer is not None
        for _ in range(50):
            assigned = self._consumer.assignment()
            if assigned:
                return set(assigned)
            await asyncio.sleep(0.1)
        raise TimeoutError(f"kafka consumer {self.group_id} was not assigned partitions")

    async def _loop(self) -> None:
        probe = Probe()
        loop = asyncio.get_running_loop()
        last_refresh = 0.0
        while not self._stop.is_set():
            consumer = self._consumer
            if consumer is None:
                raise RuntimeError("kafka consumer is gone")
            if probe.due():
                await self._probe()
            if self._missing and loop.time() - last_refresh >= 1.0:
                last_refresh = loop.time()
                try:
                    await self._refresh_missing(consumer)
                except Exception as exc:
                    self.health.note(exc)
            if not self._subscribed():
                await asyncio.sleep(0.2)
                continue
            batches = await consumer.getmany(timeout_ms=200, max_records=100)
            for tp, messages in batches.items():
                for message in messages:
                    self._next[tp] = int(message.offset) + 1
                    self.ring.append(_event(self.name, tp, message))

    async def _probe(self) -> None:
        """aiokafka retries a lost broker without raising. Ask the cluster: while it does not
        answer the watcher is `reconnecting` (checks report infra); offsets resume, no gap."""
        admin = self._admin
        if admin is None:
            return
        try:
            await asyncio.wait_for(admin.describe_cluster(), PROBE_TIMEOUT_S)
        except Exception as exc:
            self.health.down(exc if str(exc) else "kafka cluster did not answer")
            return
        if self.health.state != "running":
            self.health.up(lost=False)


class _Resume(ConsumerRebalanceListener):  # type: ignore[misc]
    """Seek new assignments to the watcher's tracked offsets; remember fresh ones."""

    def __init__(self, watcher: KafkaWatcher, consumer: AIOKafkaConsumer) -> None:
        self.watcher = watcher
        self.consumer = consumer

    async def on_partitions_revoked(self, revoked: Any) -> None:
        return None

    async def on_partitions_assigned(self, assigned: Any) -> None:
        for tp in assigned:
            known = self.watcher._next.get(tp)
            if known is not None:
                self.consumer.seek(tp, known)
            elif tp.topic in self.watcher._appeared:
                # Created after arm: every message in it is new, including the first one.
                self.watcher._next[tp] = 0
                self.consumer.seek(tp, 0)
            else:
                try:
                    self.watcher._next[tp] = int(await self.consumer.position(tp))
                except Exception as exc:
                    self.watcher.health.note(exc)


async def _quiet_stop(consumer: AIOKafkaConsumer, admin: AIOKafkaAdminClient) -> None:
    for closer in (consumer.stop, admin.close):
        try:
            await closer()
        except Exception:
            continue


def trace_from_headers(headers: list[tuple[str, bytes]] | None) -> str | None:
    for key, value in headers or []:
        if key == "traceparent" and value:
            parts = value.decode().split("-")
            if len(parts) >= 3:
                return parts[1]
    return None


def _event(source: str, tp: TopicPartition, message: Any) -> ChangeEvent:
    body = _json(message.value)
    return ChangeEvent(
        source=source,
        kind="kafka",
        entity=tp.topic,
        op="publish",
        key=_text(message.key),
        after=body,
        ts=datetime.now(UTC),
        trace_id=trace_from_headers(message.headers),
        raw={
            "offset": int(message.offset),
            "partition": int(tp.partition),
            "headers": _headers(message.headers),
        },
    )


def _json(payload: object) -> dict[str, object] | None:
    if isinstance(payload, dict):
        return {str(key): value for key, value in payload.items()}
    if isinstance(payload, bytes):
        try:
            loaded = json.loads(payload)
        except json.JSONDecodeError:
            return {"raw": payload.decode(errors="replace")[:500]}
        if isinstance(loaded, dict):
            return {str(key): value for key, value in loaded.items()}
    return None


def _text(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return str(value)


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _offsets(value: object) -> dict[tuple[str, int], int]:
    if not isinstance(value, dict):
        return {}
    found: dict[tuple[str, int], int] = {}
    for key, offset in value.items():
        topic, _, partition = str(key).rpartition(":")
        if topic:
            found[(topic, int(partition))] = int(offset)
    return found


def _raw(event: ChangeEvent, key: str) -> int:
    raw = event.raw or {}
    value = raw.get(key)
    return int(value) if isinstance(value, int) else 0


def _headers(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    found: dict[str, str] = {}
    for key, value in list(headers or [])[:20]:
        if isinstance(value, bytes):
            found[str(key)] = value.decode(errors="replace")[:200]
        elif value is not None:
            found[str(key)] = str(value)[:200]
    return found
