"""Watcher contract. arm records a position; collect returns events after it."""

from datetime import datetime
from typing import Literal, Protocol

from pydantic import BaseModel, Field


class ChangeEvent(BaseModel):
    source: str
    kind: Literal["db", "kafka", "nats", "redis", "rabbit", "log"]
    entity: str
    op: str
    key: str | None = None
    before: dict[str, object] | None = None
    after: dict[str, object] | None = None
    ts: datetime
    trace_id: str | None = None
    raw: dict[str, object] | None = None
    seq: int = 0


class Cursor(BaseModel):
    watcher: str
    position: dict[str, object] = Field(default_factory=dict)


def position_int(position: dict[str, object], key: str) -> int:
    value = position.get(key)
    if isinstance(value, int):
        return value
    return 0


class Watcher(Protocol):
    name: str

    async def start(self) -> None: ...

    async def arm(self, entities: list[str]) -> Cursor: ...

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]: ...

    async def close(self) -> None: ...
