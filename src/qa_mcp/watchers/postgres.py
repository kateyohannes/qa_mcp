"""Postgres audit-trigger watcher, plus a wal2json stream for databases we must not alter."""

import asyncio
import re
import select
import threading
from datetime import UTC, datetime
from typing import Any

import psycopg
import psycopg2
from psycopg.rows import dict_row
from psycopg2.extras import LogicalReplicationConnection

from qa_mcp.watchers.base import ChangeEvent, Cursor, position_int
from qa_mcp.watchers.health import Health, supervise_thread
from qa_mcp.watchers.ring import Ring

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

_AUDIT_TABLE = """
CREATE TABLE IF NOT EXISTS qa_audit (
  id bigserial PRIMARY KEY,
  tbl text NOT NULL,
  op text NOT NULL,
  row_before jsonb,
  row_after jsonb,
  ts timestamptz NOT NULL DEFAULT now()
)
"""

_AUDIT_FUNCTION = """
CREATE OR REPLACE FUNCTION qa_audit_fn() RETURNS trigger AS $$
BEGIN
  INSERT INTO qa_audit (tbl, op, row_before, row_after)
  VALUES (
    TG_TABLE_NAME,
    TG_OP,
    CASE WHEN TG_OP = 'INSERT' THEN NULL ELSE to_jsonb(OLD) END,
    CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE to_jsonb(NEW) END
  );
  RETURN COALESCE(NEW, OLD);
END $$ LANGUAGE plpgsql;
"""


class PostgresWatcher:
    """Mode A: read qa_audit after the id captured at arm time."""

    def __init__(self, name: str, url: str, *, install_triggers: bool) -> None:
        self.name = name
        self.url = url
        self.install_triggers = install_triggers
        self.ring = Ring()
        self._schema = False
        self._tables: set[str] = set()
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            await self._prepare([])

    async def arm(self, entities: list[str]) -> Cursor:
        async with self._lock:
            await self._prepare(entities)
            last_id = await self._max_id()
            return Cursor(
                watcher=self.name,
                position={"id": last_id, "seq": self.ring.seq, "entities": entities},
            )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        entities = set(_strings(cursor.position.get("entities")))
        since_id = position_int(cursor.position, "id")
        found: list[ChangeEvent] = []
        for row in await self._rows_after(since_id):
            event = _change(self.name, row)
            if entities and event.entity not in entities:
                continue
            if event.ts > until:
                continue
            found.append(event)
        return found

    async def close(self) -> None:
        return None

    async def _prepare(self, tables: list[str]) -> None:
        if not self.install_triggers:
            return
        fresh = [table for table in tables if table not in self._tables]
        if self._schema and not fresh:
            return
        async with await psycopg.AsyncConnection.connect(self.url, connect_timeout=5) as conn:
            await conn.execute(_AUDIT_TABLE)
            await conn.execute(_AUDIT_FUNCTION)
            for table in fresh:
                if _IDENT.fullmatch(table) is None:
                    raise ValueError(f"table name {table!r} is not an identifier")
                await conn.execute(f"DROP TRIGGER IF EXISTS qa_audit_{table} ON {table}")
                await conn.execute(
                    f"CREATE TRIGGER qa_audit_{table} AFTER INSERT OR UPDATE OR DELETE ON {table} "
                    "FOR EACH ROW EXECUTE FUNCTION qa_audit_fn()"
                )
            await conn.commit()
        self._schema = True
        self._tables.update(fresh)

    async def _max_id(self) -> int:
        async with await psycopg.AsyncConnection.connect(self.url, connect_timeout=5) as conn:
            cur = await conn.execute("SELECT COALESCE(max(id), 0) FROM qa_audit")
            row = await cur.fetchone()
        if row is None:
            return 0
        return int(row[0])

    async def _rows_after(self, since_id: int) -> list[dict[str, Any]]:
        async with await psycopg.AsyncConnection.connect(
            self.url, connect_timeout=5, row_factory=dict_row
        ) as conn:
            cur = await conn.execute(
                "SELECT id, tbl, op, row_before, row_after, ts FROM qa_audit WHERE id > %s "
                "ORDER BY id",
                (since_id,),
            )
            fetched = await cur.fetchall()
        return list(fetched)


class LogicalPostgresWatcher:
    """Mode B: wal2json. close() drops the slot. start() drops inactive qa_mcp* slots."""

    def __init__(self, url: str, slot: str = "qa_mcp") -> None:
        self.name = "pg_logical"
        self.url = url
        self.slot = slot
        self.ring = Ring()
        self.health = Health("pg_logical")
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._conn: Any = None

    async def start(self) -> None:
        if self._thread is not None:
            return
        await asyncio.to_thread(self._drop_slot)
        await asyncio.to_thread(self._create_slot)
        self._stop.clear()
        self._thread = threading.Thread(
            target=supervise_thread,
            args=(self.health, self._stream, self._stop),
            name="pg-logical",
            daemon=True,
        )
        self._thread.start()

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        return Cursor(watcher=self.name, position={"seq": self.ring.seq, "entities": entities})

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        seq = position_int(cursor.position, "seq")
        return [event for event in self.ring.since(seq) if event.ts <= until]

    async def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            await asyncio.to_thread(self._thread.join, 5)
            self._thread = None
        await asyncio.to_thread(self._drop_slot)

    def _stream(self) -> None:
        conn = psycopg2.connect(self.url, connection_factory=LogicalReplicationConnection)
        self._conn = conn
        try:
            cur = conn.cursor()
            cur.start_replication(
                slot_name=self.slot,
                decode=True,
                options={"format-version": "2"},
            )
            # The slot keeps unread changes while disconnected: resuming loses nothing.
            self.health.up(lost=False)
            while not self._stop.is_set():
                ready, _, _ = select.select([cur], [], [], 0.5)
                if not ready:
                    continue
                msg = cur.read_message()
                if msg is None:
                    continue
                self.ring.append(
                    ChangeEvent(
                        source=self.name,
                        kind="db",
                        entity="wal",
                        op="change",
                        after={"json": str(msg.payload)[:500]},
                        ts=datetime.now(UTC),
                        raw={"data_start": str(msg.data_start)},
                    )
                )
                cur.send_feedback(flush_lsn=msg.data_start)
        finally:
            _close_quietly(conn)
            self._conn = None

    def _create_slot(self) -> None:
        with psycopg.connect(self.url, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = %s",
                    (self.slot,),
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        "SELECT pg_create_logical_replication_slot(%s, 'wal2json')",
                        (self.slot,),
                    )
            conn.commit()

    def _drop_slot(self) -> None:
        with psycopg.connect(self.url, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots "
                    "WHERE slot_name = %s AND active_pid IS NOT NULL",
                    (self.slot,),
                )
            conn.commit()
        with psycopg.connect(self.url, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                    "WHERE slot_name = %s",
                    (self.slot,),
                )
            conn.commit()

    def _drop_inactive_slots(self) -> None:
        with psycopg.connect(self.url, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slot_name FROM pg_replication_slots "
                    "WHERE slot_name LIKE 'qa_mcp%' AND NOT active"
                )
                names = [str(row[0]) for row in cur.fetchall()]
                for name in names:
                    cur.execute("SELECT pg_drop_replication_slot(%s)", (name,))
            conn.commit()


def _close_quietly(conn: Any) -> None:
    try:
        conn.close()
    except Exception:
        return


def _change(source: str, row: dict[str, Any]) -> ChangeEvent:
    after = _object(row["row_after"])
    before = _object(row["row_before"])
    return ChangeEvent(
        source=source,
        kind="db",
        entity=str(row["tbl"]),
        op=str(row["op"]),
        before=before,
        after=after,
        ts=_aware(row["ts"]),
        trace_id=_trace(after) or _trace(before),
        raw={"id": int(row["id"])},
    )


def _object(value: object) -> dict[str, object] | None:
    if isinstance(value, dict):
        return {str(key): item for key, item in value.items()}
    return None


def _trace(row: dict[str, object] | None) -> str | None:
    if row is None:
        return None
    value = row.get("trace_id")
    return str(value) if isinstance(value, str) and value else None


def _aware(value: object) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value
    return datetime.now(UTC)


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]
