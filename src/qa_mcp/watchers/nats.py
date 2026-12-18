"""NATS core subscriber. arm() subscribes; collect() returns messages published after that."""

from datetime import UTC, datetime
from typing import Any

import nats

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.ring import Ring


def jetstream_consumed(ack_floor: int, seq: int) -> bool:
    """A durable consumer has passed a message once its ack floor reaches that sequence."""
    return ack_floor >= seq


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
        self._client: Any = None
        self._js: Any = None
        self._subjects: set[str] = set()
        self._floors: dict[str, int] = {}
        self._seen: set[tuple[str, int]] = set()
        self._consumers: list[tuple[str, str]] = []

    async def start(self) -> None:
        if self._client is not None or not self.url:
            return
        self._client = await nats.connect(self.url, connect_timeout=2)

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
        if named and client is not None:
            self._js = client.jetstream()
            for stream in named:
                info = await self._js.stream_info(stream)
                self._floors[stream] = int(info.state.last_seq)
        elif client is not None:
            for subject in entities:
                if subject in self._subjects:
                    continue
                await client.subscribe(subject, cb=self._on_message)
                self._subjects.add(subject)
        for pair in consumers or []:
            if pair not in self._consumers:
                self._consumers.append(pair)
        return Cursor(
            watcher=self.name,
            position={"seq": self.ring.seq, "entities": entities, "streams": named},
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        await self._read_after_floor()
        await self._apply_acks()
        start = position_int(cursor.position, "seq")
        raw = cursor.position.get("entities")
        names = {str(item) for item in raw} if isinstance(raw, list) else set()
        return [
            event
            for event in self.ring.since(start)
            if event.ts <= until and (not names or event.entity in names)
        ]

    async def _read_after_floor(self) -> None:
        js = self._js
        if js is None:
            return
        for stream, floor in list(self._floors.items()):
            info = await js.stream_info(stream)
            last = int(info.state.last_seq)
            for seq in range(floor + 1, last + 1):
                if (stream, seq) in self._seen:
                    continue
                try:
                    msg = await js.get_msg(stream, seq=seq)
                except Exception:
                    continue
                self._seen.add((stream, seq))
                data = bytes(msg.data).decode("utf-8", errors="replace")[:500]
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

    async def _apply_acks(self) -> None:
        js = self._js
        if js is None:
            return
        for stream, durable in self._consumers:
            try:
                info = await js.consumer_info(stream, durable)
            except Exception:
                continue
            floor = int(info.ack_floor.stream_seq)
            pending = int(info.num_pending)
            for event in self.ring.since(0):
                raw = event.raw or {}
                seq = raw.get("seq")
                if raw.get("stream") != stream or not isinstance(seq, int):
                    continue
                mark_consumed(event, floor, seq, pending, durable)

    async def close(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.drain()

    async def _on_message(self, msg: Any) -> None:
        data = bytes(msg.data).decode("utf-8", errors="replace")[:500]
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
