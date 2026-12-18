"""Bounded memory of recent change events. arm/collect read this instead of reconnecting.

When the buffer is full the oldest events are dropped. `lost_since(seq)` tells a collector
that events after its cursor were dropped, so an empty result is not trusted."""

import json
import os
from collections import deque

from qa_mcp.watchers.base import ChangeEvent

DEFAULT_SIZE = 20_000
DEFAULT_EVENT_BYTES = 1_048_576


def max_event_bytes() -> int:
    """Largest `before`/`after` payload kept per event (QA_MCP_MAX_EVENT_BYTES, default 1 MiB).
    Bigger payloads keep their top-level scalar fields (ids still match) and are marked."""
    try:
        value = int(os.environ.get("QA_MCP_MAX_EVENT_BYTES", ""))
    except ValueError:
        return DEFAULT_EVENT_BYTES
    return value if value > 0 else DEFAULT_EVENT_BYTES


def bound_payload(payload: dict[str, object] | None, limit: int) -> dict[str, object] | None:
    if payload is None:
        return None
    try:
        size = len(json.dumps(payload, default=str))
    except (TypeError, ValueError):
        return payload
    if size <= limit:
        return payload
    kept: dict[str, object] = {
        key: value
        for key, value in payload.items()
        if isinstance(value, (str, int, float, bool)) or value is None
        if not isinstance(value, str) or len(value) <= 1024
    }
    kept["_truncated"] = True
    kept["_bytes"] = size
    return kept


def ring_size() -> int:
    raw = os.environ.get("QA_MCP_RING_SIZE", "")
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_SIZE
    return value if value > 0 else DEFAULT_SIZE


class Ring:
    def __init__(self, maxlen: int | None = None) -> None:
        self.maxlen = maxlen or ring_size()
        self._events: deque[ChangeEvent] = deque(maxlen=self.maxlen)
        self.seq = 0
        self.dropped = 0
        self.max_event_bytes = max_event_bytes()

    def __len__(self) -> int:
        return len(self._events)

    def append(self, event: ChangeEvent) -> ChangeEvent:
        self.seq += 1
        update: dict[str, object] = {"seq": self.seq}
        if event.after is not None or event.before is not None:
            update["after"] = bound_payload(event.after, self.max_event_bytes)
            update["before"] = bound_payload(event.before, self.max_event_bytes)
        stored = event.model_copy(update=update)
        if len(self._events) == self.maxlen:
            self.dropped += 1
        self._events.append(stored)
        return stored

    def since(self, seq: int) -> list[ChangeEvent]:
        return [event for event in self._events if event.seq > seq]

    def lost_since(self, seq: int) -> int:
        """How many events with seq > `seq` were dropped by overflow (0 if none)."""
        if not self._events:
            return 0
        oldest = self._events[0].seq
        return max(0, oldest - seq - 1)
