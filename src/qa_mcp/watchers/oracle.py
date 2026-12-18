"""Oracle change tail. Triggers write qa_cdc; this watcher reads rows after the cursor."""

import asyncio
from datetime import UTC, datetime
from typing import Any
from urllib.parse import unquote, urlsplit

from qa_mcp.optional import need
from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health, supervise
from qa_mcp.watchers.ring import Ring


def parse_oracle_url(url: str) -> tuple[str, str, str]:
    parsed = urlsplit(url)
    service = parsed.path.strip("/") or "FREEPDB1"
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 1521
    user = unquote(parsed.username or "system")
    password = unquote(parsed.password or "")
    return user, password, f"{host}:{port}/{service}"


class OracleWatcher:
    name = "oracle"

    def __init__(self, name: str = "oracle", url: str = "") -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self.health = Health(f"oracle:{name}")
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._seen = 0

    async def start(self) -> None:
        if not self.url or self._task is not None:
            return
        self._seen = await asyncio.to_thread(self._max_id)
        self._stop.clear()
        self._task = asyncio.create_task(
            supervise(self.health, self._listen, self._stop), name=f"oracle-{self.name}"
        )

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        return Cursor(
            watcher=self.name,
            position={"seq": self.ring.seq, "entities": entities},
        )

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
        self._stop.set()
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _listen(self) -> None:
        marked = False
        while not self._stop.is_set():
            rows = await asyncio.wait_for(asyncio.to_thread(self._fetch, self._seen), 15)
            if not marked:
                # Polling resumes from the last id seen: an outage loses nothing.
                self.health.up(lost=False)
                marked = True
            for row_id, entity, op, payload in rows:
                self._seen = max(self._seen, row_id)
                self.ring.append(
                    ChangeEvent(
                        source=self.name,
                        kind="db",
                        entity=entity,
                        op=op,
                        after={"payload": payload},
                        ts=datetime.now(UTC),
                    )
                )
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=0.2)
            except TimeoutError:
                continue

    def _connect(self) -> Any:
        user, password, dsn = parse_oracle_url(self.url)
        need("oracledb")
        import oracledb

        return oracledb.connect(user=user, password=password, dsn=dsn)

    def _max_id(self) -> int:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT NVL(MAX(id), 0) FROM qa_cdc")
                row = cursor.fetchone()
        return int(row[0]) if row else 0

    def _fetch(self, after: int) -> list[tuple[int, str, str, str]]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT id, entity, op, payload FROM qa_cdc WHERE id > :after ORDER BY id",
                    after=after,
                )
                found = cursor.fetchall()
        return [(int(row[0]), str(row[1]), str(row[2]), str(row[3] or "")) for row in found]
