"""NATS core subscriber. arm() subscribes; collect() returns messages published after that."""

import asyncio
from datetime import UTC, datetime
from typing import Any

from qa_mcp.optional import need
from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health
from qa_mcp.watchers.ring import Ring


def jetstream_consumed(ack_floor: int, seq: int) -> bool:
    """A durable consumer has passed a message once its ack floor reaches that sequence."""
    return ack_floor >= seq


def dead_letter_entity(stream: str, durable: str) -> str:
    return f"$dead/{stream}/{durable}"


def dead_lettered(events: list[ChangeEvent], stream: str, durable: str, seq: int) -> str | None:
    """The JetStream advisory reason when this consumer gave up on `seq`, else None."""
    entity = dead_letter_entity(stream, durable)
    for event in events:
        after = event.after or {}
        if event.kind == "nats" and event.op == "dead" and event.entity == entity:
            if after.get("stream_seq") == seq:
                return str(after.get("reason"))
    return None


def mark_consumed(
    event: ChangeEvent,
    ack_floor: int,
    seq: int,
    pending: int | None = None,
    durable: str | None = None,
) -> ChangeEvent:
    """Record whether a JetStream consumer has acked this sequence (per durable when given)."""
    raw = dict(event.raw or {})
    consumed = jetstream_consumed(ack_floor, seq)
    raw["consumed"] = consumed
    if durable is not None:
        by = dict(raw.get("consumed_by") or {})  # type: ignore[call-overload]
        by[durable] = consumed
        raw["consumed_by"] = by
    raw["seq"] = seq
    if pending is not None:
        raw["num_pending"] = pending
    event.raw = raw
    return event


class NatsWatcher:
    name = "nats"

    def __init__(self, name: str = "nats", url: str = "") -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self.health = Health(f"nats:{name}")
        # (stream, durable) -> why consumer_info failed; such a durable's "consumed" is unknown.
        self.ack_errors: dict[tuple[str, str], str] = {}
        self._client: Any = None
        self._js: Any = None
        self._subjects: set[str] = set()
        self._floors: dict[str, int] = {}
        self._read_lock = asyncio.Lock()
        self._consumers: list[tuple[str, str]] = []

    async def start(self) -> None:
        if self._client is not None or not self.url:
            return
        need("nats")
        import nats

        self._client = await nats.connect(
            self.url,
            connect_timeout=2,
            max_reconnect_attempts=-1,
            # The default 2-minute ping interval hides an outage for minutes.
            ping_interval=5,
            max_outstanding_pings=2,
            disconnected_cb=self._disconnected,
            reconnected_cb=self._reconnected,
            error_cb=self._error,
        )

    async def _disconnected(self) -> None:
        if self._client is not None and not self._client.is_closed:
            self.health.down("nats connection lost")

    async def _reconnected(self) -> None:
        # JetStream reads are by sequence and lose nothing; core subscriptions miss
        # whatever was published while disconnected.
        self.health.up(lost=bool(self._subjects))

    async def _error(self, exc: Exception) -> None:
        self.health.note(exc)

    async def arm(
        self,
        entities: list[str],
        *,
        streams: list[str] | None = None,
        consumers: list[tuple[str, str]] | None = None,
    ) -> Cursor:
        await self.start()
        client = self._client
        named = [item for item in (streams or []) if item]
        starts: dict[str, int] = {}
        if named and client is not None:
            self._js = client.jetstream()
            for stream in named:
                info = await self._js.stream_info(stream)
                starts[stream] = int(info.state.last_seq)
                self._floors.setdefault(stream, starts[stream])
        elif client is not None:
            for subject in entities:
                if subject in self._subjects:
                    continue
                await client.subscribe(subject, cb=self._on_message)
                self._subjects.add(subject)
        for pair in consumers or []:
            if pair not in self._consumers:
                self._consumers.append(pair)
                await self._watch_dead_letters(*pair)
        if client is not None:
            await client.flush()
        return Cursor(
            watcher=self.name,
            position={
                "seq": self.ring.seq,
                "entities": entities,
                "streams": named,
                "starts": starts,
            },
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        async with self._read_lock:
            await self._read_after_floor()
            await self._apply_acks()
        start = position_int(cursor.position, "seq")
        raw = cursor.position.get("entities")
        names = {str(item) for item in raw} if isinstance(raw, list) else set()
        starts = cursor.position.get("starts")

        def relevant(event: ChangeEvent) -> bool:
            if event.op == "dead":
                return True
            data = event.raw or {}
            stream = data.get("stream")
            if isinstance(starts, dict) and starts:
                if not isinstance(stream, str) or stream not in starts:
                    return False
                if position_int(data, "seq") <= starts[stream]:
                    return False
            return not names or event.entity in names

        return [event for event in self.ring.since(start) if event.ts <= until and relevant(event)]

    async def _read_after_floor(self) -> None:
        js = self._js
        if js is None:
            return
        for stream, floor in list(self._floors.items()):
            info = await js.stream_info(stream)
            last = int(info.state.last_seq)
            for seq in range(floor + 1, last + 1):
                try:
                    msg = await js.get_msg(stream, seq=seq)
                except Exception as exc:
                    # Deleted (work-queue retention, purge) or a transient error: retried on
                    # the next collect, and kept in health for the record.
                    self.health.note(f"{stream} seq {seq}: {exc}")
                    raise RuntimeError(f"missing JetStream evidence {stream}:{seq}") from exc
                data = bytes(msg.data).decode("utf-8", errors="replace")
                self.ring.append(
                    ChangeEvent(
                        source=self.name,
                        kind="nats",
                        entity=str(msg.subject),
                        op="publish",
                        after=_payload(data),
                        ts=datetime.now(UTC),
                        raw={"seq": seq, "stream": stream, "headers": _headers(msg)},
                    )
                )
                self._floors[stream] = seq

    async def _apply_acks(self) -> None:
        js = self._js
        if js is None:
            return
        for stream, durable in self._consumers:
            try:
                info = await js.consumer_info(stream, durable)
            except Exception as exc:
                self.ack_errors[(stream, durable)] = f"consumer_info {stream}/{durable}: {exc}"
                continue
            self.ack_errors.pop((stream, durable), None)
            floor = int(info.ack_floor.stream_seq)
            pending = int(info.num_pending)
            for event in self.ring.since(0):
                raw = event.raw or {}
                seq = raw.get("seq")
                if raw.get("stream") != stream or not isinstance(seq, int):
                    continue
                mark_consumed(event, floor, seq, pending, durable)

    async def _watch_dead_letters(self, stream: str, durable: str) -> None:
        """JetStream's own dead-letter signals for this consumer: max deliveries reached, or
        the message was terminated (AckTerm). Recorded as entity `$dead/<stream>/<durable>`."""
        client = self._client
        if client is None:
            return
        for kind, reason in (
            ("MAX_DELIVERIES", "max_deliveries"),
            ("MSG_TERMINATED", "terminated"),
        ):
            subject = f"$JS.EVENT.ADVISORY.CONSUMER.{kind}.{stream}.{durable}"
            if subject in self._subjects:
                continue
            await client.subscribe(subject, cb=self._advisory(stream, durable, reason))
            self._subjects.add(subject)

    def _advisory(self, stream: str, durable: str, reason: str) -> Any:
        async def handle(msg: Any) -> None:
            self.accept_advisory(stream, durable, reason, bytes(msg.data))

        return handle

    def accept_advisory(self, stream: str, durable: str, reason: str, data: bytes) -> ChangeEvent:
        import json

        try:
            payload = json.loads(data)
        except ValueError:
            payload = {}
        seq = payload.get("stream_seq") if isinstance(payload, dict) else None
        return self.ring.append(
            ChangeEvent(
                source=self.name,
                kind="nats",
                entity=dead_letter_entity(stream, durable),
                op="dead",
                after={"stream_seq": seq, "reason": reason},
                ts=datetime.now(UTC),
            )
        )

    async def close(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.drain()

    async def _on_message(self, msg: Any) -> None:
        data = bytes(msg.data).decode("utf-8", errors="replace")
        self.ring.append(
            ChangeEvent(
                source=self.name,
                kind="nats",
                entity=str(msg.subject),
                op="publish",
                after=_payload(data),
                ts=datetime.now(UTC),
                raw={"headers": _headers(msg)},
            )
        )


def _payload(data: str) -> dict[str, object]:
    """JSON objects become fields (so `match` works); anything else stays under `data`."""
    import json

    try:
        loaded = json.loads(data)
    except ValueError:
        return {"data": data}
    if isinstance(loaded, dict):
        return {str(key): value for key, value in loaded.items()}
    return {"data": data}


def _headers(msg: Any) -> dict[str, str]:
    headers = getattr(msg, "headers", None) or getattr(msg, "header", None)
    if not isinstance(headers, dict):
        return {}
    return {str(key): str(value)[:200] for key, value in list(headers.items())[:20]}
