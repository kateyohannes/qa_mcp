"""Bounded memory of recent change events. arm/collect read this instead of reconnecting."""

from collections import deque

from qa_mcp.watchers.base import ChangeEvent


class Ring:
    def __init__(self, maxlen: int = 10_000) -> None:
        self.maxlen = maxlen
        self._events: deque[ChangeEvent] = deque(maxlen=maxlen)
        self.seq = 0

    def __len__(self) -> int:
        return len(self._events)

    def append(self, event: ChangeEvent) -> ChangeEvent:
        self.seq += 1
        stored = event.model_copy(update={"seq": self.seq})
        self._events.append(stored)
        return stored

    def since(self, seq: int) -> list[ChangeEvent]:
        return [event for event in self._events if event.seq > seq]
