"""MySQL row-binlog watcher. An empty URL keeps the in-memory push() path for tests."""

import threading
import time
from datetime import UTC, datetime
from typing import Any
from urllib.parse import unquote, urlsplit

from qa_mcp.optional import need
from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health, supervise_thread
from qa_mcp.watchers.ring import Ring


def row_event(
    table: str,
    before: dict[str, object] | None,
    after: dict[str, object] | None,
    seq: int = 0,
) -> ChangeEvent:
    if before is None:
        op = "INSERT"
    elif after is None:
        op = "DELETE"
    else:
        op = "UPDATE"
    return ChangeEvent(
        source="mysql",
        kind="db",
        entity=table,
        op=op,
        before=before,
        after=after,
        ts=datetime.now(UTC),
        seq=seq,
    )


class MysqlBinlogWatcher:
    name = "mysql"

    def __init__(self, name: str = "mysql", url: str = "") -> None:
        self.name = name
        self.url = url
        self.ring = Ring()
        self.health = Health(f"mysql:{name}")
        self._log_file: str | None = None
        self._log_pos: int | None = None
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._entities: list[str] = []

    def push(self, event: ChangeEvent) -> None:
        with self._lock:
            self.ring.append(event)

    async def start(self) -> None:
        if not self.url or self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=supervise_thread,
            args=(self.health, self._stream, self._stop),
            name=f"mysql-{self.name}",
            daemon=True,
        )
        self._thread.start()

    async def arm(self, entities: list[str]) -> Cursor:
        self._entities = entities
        await self.start()
        with self._lock:
            seq = self.ring.seq
        return Cursor(watcher=self.name, position={"seq": seq, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        start = position_int(cursor.position, "seq")
        names = set(_strings(cursor.position.get("entities"))) or set(self._entities)
        with self._lock:
            events = self.ring.since(start)
        return [event for event in events if event.entity in names and event.ts <= until]

    async def close(self) -> None:
        self._stop.set()
        thread = self._thread
        self._thread = None
        if thread is not None:
            thread.join(timeout=3)

    def _stream(self) -> None:
        need("pymysqlreplication")
        from pymysqlreplication import BinLogStreamReader
        from pymysqlreplication.row_event import (
            DeleteRowsEvent,
            UpdateRowsEvent,
            WriteRowsEvent,
        )

        settings, schema = _mysql_settings(self.url)
        resume = self._log_file is not None and self._log_pos is not None
        options: dict[str, Any] = {}
        if resume:
            # Continue from the last binlog position read: an outage loses nothing.
            options = {"resume_stream": True, "log_file": self._log_file, "log_pos": self._log_pos}
        stream = BinLogStreamReader(
            connection_settings=settings,
            server_id=101,
            blocking=False,
            only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent],
            only_schemas=[schema] if schema else None,
            **options,
        )
        marked = False
        try:
            while not self._stop.is_set():
                event = stream.fetchone()
                if not marked:
                    self.health.up(lost=not resume)
                    marked = True
                if stream.log_file:
                    self._log_file = stream.log_file
                    self._log_pos = stream.log_pos
                if event is None:
                    time.sleep(0.05)
                    continue
                self._record(event)
        finally:
            stream.close()

    def _record(self, event: Any) -> None:
        table = str(getattr(event, "table", "") or "")
        for row in getattr(event, "rows", []):
            if not isinstance(row, dict):
                continue
            before, after, op = _row(row, type(event).__name__)
            self.push(
                ChangeEvent(
                    source=self.name,
                    kind="db",
                    entity=table,
                    op=op,
                    before=before,
                    after=after,
                    ts=datetime.now(UTC),
                )
            )


def _row(
    row: dict[str, Any], kind: str
) -> tuple[dict[str, object] | None, dict[str, object] | None, str]:
    if kind == "UpdateRowsEvent":
        return _plain(row.get("before_values")), _plain(row.get("after_values")), "UPDATE"
    if kind == "DeleteRowsEvent":
        return _plain(row.get("values")), None, "DELETE"
    return None, _plain(row.get("values")), "INSERT"


def _plain(value: object) -> dict[str, object] | None:
    if not isinstance(value, dict):
        return None
    return {str(key): _value(item) for key, item in value.items()}


def _value(value: object) -> object:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _mysql_settings(url: str) -> tuple[dict[str, object], str]:
    parsed = urlsplit(url)
    return (
        {
            "host": parsed.hostname or "127.0.0.1",
            "port": parsed.port or 3306,
            "user": unquote(parsed.username or "root"),
            "passwd": unquote(parsed.password or ""),
        },
        parsed.path.strip("/"),
    )


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item) for item in value]
