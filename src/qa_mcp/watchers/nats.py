"""NATS core subscriber. arm() subscribes; collect() returns messages published after that."""

from datetime import UTC, datetime
from typing import Any

import nats

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.ring import Ring


def jetstream_consumed(ack_floor: int, seq: int) -> bool:
    """A durable consumer has passed a message once its ack floor reaches that sequence."""
    return ack_floor >= seq


class NatsWatcher:
    name = "nats"

    def __init__(self, name: str = "nats", url: str = "") -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self._client: Any = None
        self._subjects: set[str] = set()

    async def start(self) -> None:
        if self._client is not None or not self.url:
            return
        self._client = await nats.connect(self.url, connect_timeout=2)

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        client = self._client
        if client is not None:
            for subject in entities:
                if subject in self._subjects:
                    continue
                await client.subscribe(subject, cb=self._on_message)
                self._subjects.add(subject)
        return Cursor(watcher=self.name, position={"seq": self.ring.seq, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        raw = cursor.position.get("entities")
        names = {str(item) for item in raw} if isinstance(raw, list) else set()
        return [
            event
            for event in self.ring.since(start)
            if event.ts <= until and (not names or event.entity in names)
        ]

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
                after={"data": data},
                ts=datetime.now(UTC),
            )
        )
