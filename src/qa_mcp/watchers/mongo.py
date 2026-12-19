"""Mongo change stream. The cursor is the ring position taken at arm time."""

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from motor.motor_asyncio import AsyncIOMotorClient

from qa_mcp.optional import need
from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health, supervise
from qa_mcp.watchers.ring import Ring


def _motor_client(url: str) -> "AsyncIOMotorClient[dict[str, Any]]":
    need("motor")
    from motor.motor_asyncio import AsyncIOMotorClient

    return AsyncIOMotorClient(url, serverSelectionTimeoutMS=2000)


_OPS = {"insert": "INSERT", "update": "UPDATE", "replace": "UPDATE", "delete": "DELETE"}


class MongoWatcher:
    def __init__(self, name: str, url: str, database: str) -> None:
        self.name = name
        self.url = url
        self.database = database
        self.ring = Ring()
        self.health = Health(f"mongo:{name}")
        self._resume: Any = None
        self._client: AsyncIOMotorClient[dict[str, Any]] | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._ready = asyncio.Event()
        self._start_lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._start_lock:
            if self._task is not None:
                return
            await self._start()

    async def _start(self) -> None:
        self._client = _motor_client(self.url)
        await self._client.admin.command("ping")
        self._stop.clear()
        self._ready.clear()
        self._task = asyncio.create_task(
            supervise(self.health, self._watch, self._stop, reset=self._reset),
            name=f"mongo-{self.name}",
        )
        await asyncio.wait_for(self._ready.wait(), timeout=5)

    async def _reset(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        return Cursor(watcher=self.name, position={"seq": self.ring.seq, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        entities = set(_strings(cursor.position.get("entities")))
        seq = position_int(cursor.position, "seq")
        return [
            event
            for event in self.ring.since(seq)
            if event.ts <= until and (not entities or event.entity in entities)
        ]

    async def close(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._client is not None:
            self._client.close()
            self._client = None

    async def _watch(self) -> None:
        if self._client is None:
            self._client = _motor_client(self.url)
            await self._client.admin.command("ping")
        resumed = self._resume is not None
        stream = self._client[self.database].watch(
            full_document="updateLookup", resume_after=self._resume
        )
        self._ready.set()
        healthy = False
        try:
            while not self._stop.is_set():
                try:
                    document = await _next_change(stream)
                except Exception:
                    if resumed and not healthy:
                        # The resume token may have fallen off the oplog: next attempt starts
                        # fresh, and that reconnect is recorded as a gap.
                        self._resume = None
                    raise
                if not healthy:
                    healthy = True
                    self.health.up(lost=not resumed)
                if document is None:
                    continue
                token = document.get("_id")
                if token is not None:
                    self._resume = token
                namespace = document.get("ns")
                collection = ""
                if isinstance(namespace, dict):
                    collection = str(namespace.get("coll") or "")
                full = document.get("fullDocument")
                after = full if isinstance(full, dict) else None
                trace = None
                if isinstance(after, dict) and isinstance(after.get("trace_id"), str):
                    trace = str(after["trace_id"])
                op = _OPS.get(str(document.get("operationType")), "UNKNOWN")
                self.ring.append(
                    ChangeEvent(
                        source=self.name,
                        kind="db",
                        entity=collection,
                        op=op,
                        after=_plain(after),
                        ts=datetime.now(UTC),
                        trace_id=trace,
                        raw={"id": str(document.get("_id"))},
                    )
                )
        finally:
            await stream.close()


async def _next_change(stream: Any) -> dict[str, Any] | None:
    """Next change or None when idle. Errors propagate so the supervisor reconnects
    (they used to be swallowed, leaving a dead stream that looked idle forever)."""
    # try_next can hang on a dead socket; a stuck read is a disconnect (resume token: no gap).
    document = await asyncio.wait_for(stream.try_next(), 15)
    if document is None:
        await asyncio.sleep(0.05)
        return None
    if isinstance(document, dict):
        return document
    return None


def _plain(value: dict[str, Any] | None) -> dict[str, object] | None:
    if value is None:
        return None
    plain: dict[str, object] = {}
    for key, item in value.items():
        if key == "_id":
            plain[key] = str(item)
        else:
            plain[str(key)] = item
    return plain


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]
