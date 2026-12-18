"""Redis keyspace watcher. Scenario op names are normalized onto what Redis emits."""

import asyncio
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from urllib.parse import urlsplit

from redis.asyncio import Redis

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.ring import Ring

# Redis 7 implements DECRBY as INCRBY, and the keyspace event is incrby.
# A scenario op of decr therefore matches decr, decrby, and incrby.
_GROUPS = {
    "decr": {"decr", "decrby", "incrby"},
    "decrby": {"decr", "decrby", "incrby"},
    "incr": {"incr", "incrby"},
    "incrby": {"incr", "incrby"},
    "set": {"set"},
    "setex": {"set"},
    "del": {"del"},
    "expire": {"expire", "expired"},
}


def normalize_op(op: str) -> str:
    return op.lower()


def ops_match(expected: str, actual: str) -> bool:
    exp = expected.lower()
    act = actual.lower()
    group = _GROUPS.get(exp)
    if group is not None:
        return act in group
    return exp == act


class RedisWatcher:
    def __init__(self, name: str, url: str) -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self._client: Redis | None = None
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
        self._client = Redis.from_url(self.url, socket_connect_timeout=2)
        await self._client.ping()
        self._stop.clear()
        self._ready.clear()
        self._task = asyncio.create_task(self._listen(), name=f"redis-{self.name}")
        await asyncio.wait_for(self._ready.wait(), timeout=5)

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        return Cursor(watcher=self.name, position={"seq": self.ring.seq, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        entities = set(_strings(cursor.position.get("entities")))
        seq = position_int(cursor.position, "seq")
        found: list[ChangeEvent] = []
        for event in self.ring.since(seq):
            if event.ts > until:
                continue
            if entities and not any(_matches(event.entity, item) for item in entities):
                continue
            found.append(event)
        return found

    async def inspect(self, key: str, field: str | None = None) -> dict[str, object]:
        """Current state of a key: type, value (string or one hash field), ttl in seconds
        (-1 no expiry, -2 missing)."""
        await self.start()
        client = self._client
        assert client is not None
        kind = _text(await client.type(key))
        value: object = None
        if field is not None:
            value = await client.hget(key, field)
        elif kind == "string":
            value = await client.get(key)
        return {
            "type": kind,
            "value": _text(value) if value is not None else None,
            "ttl": int(await client.ttl(key)),
            "field": field,
        }

    async def close(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _listen(self) -> None:
        assert self._client is not None
        pubsub = self._client.pubsub()
        database = urlsplit(self.url).path.strip("/") or "0"
        await pubsub.psubscribe(f"__keyevent@{database}__:*")
        self._ready.set()
        try:
            while not self._stop.is_set():
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
                if not message or message.get("type") not in {"pmessage", "message"}:
                    continue
                channel = _text(message.get("channel"))
                key = _text(message.get("data"))
                op = channel.rsplit(":", 1)[-1]
                self.ring.append(
                    ChangeEvent(
                        source=self.name,
                        kind="redis",
                        entity=key,
                        op=op.lower(),
                        key=key,
                        ts=datetime.now(UTC),
                    )
                )
        finally:
            await pubsub.aclose()


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode()
    return str(value or "")


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _matches(key: str, pattern: str) -> bool:
    """Exact key, or a Redis-style glob (`*`, `?`, `[...]`)."""
    if any(char in pattern for char in "*?["):
        return fnmatchcase(key, pattern)
    return key == pattern
