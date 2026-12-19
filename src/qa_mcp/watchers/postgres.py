"""Read externally provisioned audit evidence or an operator-owned wal2json slot."""

import asyncio
import hashlib
import json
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

_AUDIT_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS qa_audit;

CREATE TABLE IF NOT EXISTS qa_audit.changes (
  id bigserial PRIMARY KEY,
  schema_name text NOT NULL,
  tbl text NOT NULL,
  op text NOT NULL,
  row_before jsonb,
  row_after jsonb,
  ts timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS qa_audit.failures (
  id bigserial PRIMARY KEY,
  schema_name text NOT NULL,
  tbl text NOT NULL,
  op text NOT NULL,
  message text NOT NULL,
  ts timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE qa_audit.changes DISABLE ROW LEVEL SECURITY;
ALTER TABLE qa_audit.failures DISABLE ROW LEVEL SECURITY;
ALTER TABLE qa_audit.changes NO FORCE ROW LEVEL SECURITY;
ALTER TABLE qa_audit.failures NO FORCE ROW LEVEL SECURITY;
REVOKE ALL ON SCHEMA qa_audit FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA qa_audit FROM PUBLIC;
"""

# SECURITY DEFINER + search_path = pg_catalog: the insert is made by the function owner
# into a schema-qualified table, not by the application role under its search path.
# The inner block commits or rolls back with the application transaction, but a failed
# insert is swallowed so that transaction still commits. The failure row is what collect()
# reports as a watcher error.
_AUDIT_FUNCTION = """
CREATE OR REPLACE FUNCTION qa_audit.capture() RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
BEGIN
  BEGIN
    INSERT INTO qa_audit.changes (schema_name, tbl, op, row_before, row_after)
    VALUES (
      TG_TABLE_SCHEMA,
      TG_TABLE_NAME,
      TG_OP,
      CASE WHEN TG_OP = 'INSERT' THEN NULL ELSE pg_catalog.to_jsonb(OLD) END,
      CASE WHEN TG_OP = 'DELETE' THEN NULL ELSE pg_catalog.to_jsonb(NEW) END
    );
  EXCEPTION WHEN OTHERS THEN
    BEGIN
      INSERT INTO qa_audit.failures (schema_name, tbl, op, message)
      VALUES (TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_OP, SQLERRM);
    EXCEPTION WHEN OTHERS THEN
      NULL;
    END;
  END;
  RETURN COALESCE(NEW, OLD);
END;
$$;
"""

_OPS = {
    "I": "INSERT",
    "U": "UPDATE",
    "D": "DELETE",
    "insert": "INSERT",
    "update": "UPDATE",
    "delete": "DELETE",
}


class PostgresWatcher:
    """Legacy install_triggers flag selects pre-provisioned audit reads, never DDL."""

    def __init__(self, name: str, url: str, *, install_triggers: bool) -> None:
        self.name = name
        self.slot = slot_name(name)
        self.url = url
        self.install_triggers = install_triggers
        self.ring = Ring()
        self.health = Health(name)
        self._lock = asyncio.Lock()
        self._logical: LogicalPostgresWatcher | None = None

    async def start(self) -> None:
        async with self._lock:
            if not self.install_triggers:
                await self._logical_watcher().start()

    async def disarm(self) -> None:
        """Disable audit mode without changing the application database."""
        async with self._lock:
            self.install_triggers = False

    async def allow_triggers(self) -> None:
        async with self._lock:
            self.install_triggers = True
            logical = self._logical
            self._logical = None
        if logical is not None:
            await logical.close()

    async def arm(self, entities: list[str]) -> Cursor:
        async with self._lock:
            qualified = [split_table(entity) for entity in entities]
            if not self.install_triggers:
                cursor = await self._logical_watcher().arm(entities)
                position = dict(cursor.position)
                position["mode"] = "logical"
                return Cursor(watcher=self.name, position=position)
            await self._check_audit(qualified)
            last_id = await self._max_id("qa_audit.changes")
            failure_id = await self._max_id("qa_audit.failures")
            return Cursor(
                watcher=self.name,
                position={
                    "mode": "audit",
                    "id": last_id,
                    "failure_id": failure_id,
                    "seq": self.ring.seq,
                    "entities": entities,
                },
            )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        if cursor.position.get("mode") == "logical":
            watcher = self._logical
            if watcher is None:
                raise RuntimeError(f"watcher {self.name} has no logical stream")
            return await watcher.collect(cursor, until)
        if not self.install_triggers:
            raise RuntimeError("audit cursor disarmed")
        entities = set(_strings(cursor.position.get("entities")))
        since_id = position_int(cursor.position, "id")
        failures = await self._failures_after(position_int(cursor.position, "failure_id"))
        if entities:
            failures = [
                row
                for row in failures
                if any(same_table(f"{row['schema_name']}.{row['tbl']}", name) for name in entities)
            ]
        if failures:
            message = "; ".join(str(row["message"]) for row in failures[:5])
            self.health.note(f"audit write failed: {message}")
            raise RuntimeError(f"audit write failed: {message}")
        found: list[ChangeEvent] = []
        for row in await self._rows_after(since_id):
            event = _change(self.name, row)
            if entities and not any(same_table(event.entity, name) for name in entities):
                continue
            if event.ts > until:
                continue
            found.append(event)
        return found

    async def close(self) -> None:
        if self._logical is not None:
            await self._logical.close()
            self._logical = None

    def _logical_watcher(self) -> "LogicalPostgresWatcher":
        if self._logical is None:
            self._logical = LogicalPostgresWatcher(
                self.url,
                self.slot,
                source=self.name,
                health=self.health,
                ring=self.ring,
            )
        return self._logical

    async def _check_audit(self, tables: list[tuple[str, str]]) -> None:
        async with self._reader() as conn:
            for schema, table in tables:
                cur = await conn.execute(
                    """SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid
                    JOIN pg_namespace n ON n.oid=c.relnamespace
                    WHERE n.nspname=%s AND c.relname=%s AND t.tgenabled IN ('O','A')
                    AND t.tgfoid=to_regprocedure('qa_audit.capture()')
                    AND t.tgtype=29 AND t.tgqual IS NULL""",
                    (schema, table),
                )
                if not await cur.fetchone():
                    raise RuntimeError(f"no active audit capture for {schema}.{table}")

    async def _max_id(self, table: str) -> int:
        async with self._reader() as conn:
            cur = await conn.execute(f"SELECT COALESCE(max(id), 0) FROM {table}")
            row = await cur.fetchone()
        if row is None:
            return 0
        return int(row[0])

    async def _rows_after(self, since_id: int) -> list[dict[str, Any]]:
        async with self._reader(row_factory=dict_row) as conn:
            cur = await conn.execute(
                "SELECT id, schema_name, tbl, op, row_before, row_after, ts "
                "FROM qa_audit.changes WHERE id > %s ORDER BY id",
                (since_id,),
            )
            fetched = await cur.fetchall()
        return list(fetched)

    async def _failures_after(self, since_id: int) -> list[dict[str, Any]]:
        async with self._reader(row_factory=dict_row) as conn:
            cur = await conn.execute(
                "SELECT id, schema_name, tbl, op, message, ts "
                "FROM qa_audit.failures WHERE id > %s ORDER BY id",
                (since_id,),
            )
            return list(await cur.fetchall())

    def _reader(self, **kwargs: Any) -> Any:
        return _ReadOnly(self.url, kwargs)


class _ReadOnly:
    """A short-lived read-only session. Evidence reads never write."""

    def __init__(self, url: str, kwargs: dict[str, Any]) -> None:
        self.url = url
        self.kwargs = kwargs
        self.conn: Any = None

    async def __aenter__(self) -> Any:
        self.conn = await psycopg.AsyncConnection.connect(
            self.url, connect_timeout=5, **self.kwargs
        )
        await self.conn.set_read_only(True)
        return self.conn

    async def __aexit__(self, *_exc: object) -> None:
        if self.conn is not None:
            await self.conn.close()


class LogicalPostgresWatcher:
    """Dedicated pre-existing slot. Only acknowledge complete transactions."""

    def __init__(
        self,
        url: str,
        slot: str = "qa_mcp",
        *,
        source: str = "pg_logical",
        health: Health | None = None,
        ring: Ring | None = None,
    ) -> None:
        self.name = source
        self.url = url
        self.slot = slot
        self.ring = ring if ring is not None else Ring()
        self.health = health if health is not None else Health("pg_logical")
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._conn: Any = None

    async def start(self) -> None:
        if self._thread is not None and self._ready.is_set():
            return
        if self._thread is not None:
            raise RuntimeError(self.health.last_error or "logical stream not ready")
        self._stop.clear()
        self._thread = threading.Thread(
            target=supervise_thread,
            args=(self.health, self._stream, self._stop),
            name="pg-logical",
            daemon=True,
        )
        self._thread.start()
        if not await asyncio.to_thread(self._ready.wait, 6):
            await self.close()
            raise RuntimeError(self.health.last_error or f"slot {self.slot} not ready")

    async def arm(self, entities: list[str]) -> Cursor:
        await self.start()
        seq = self.ring.seq
        async with _ReadOnly(self.url, {}) as conn:
            cur = await conn.execute("SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn")
            boundary = int((await cur.fetchone())[0])
        return Cursor(
            watcher=self.name, position={"seq": seq, "entities": entities, "lsn": boundary}
        )

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        seq = position_int(cursor.position, "seq")
        entities = _strings(cursor.position.get("entities"))
        if not self._ready.is_set():
            raise RuntimeError(self.health.last_error or "logical stream disconnected")
        found = [
            event
            for event in self.ring.since(seq)
            if event.ts <= until
            and position_int(event.raw or {}, "lsn") > position_int(cursor.position, "lsn")
        ]
        if not entities:
            return found
        return [
            event for event in found if any(same_table(event.entity, name) for name in entities)
        ]

    async def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            await asyncio.to_thread(self._thread.join, 5)
            if self._thread.is_alive():
                raise RuntimeError("logical stream did not stop")
            self._thread = None

    def _stream(self) -> None:
        conn = psycopg2.connect(
            self.url, connection_factory=LogicalReplicationConnection, connect_timeout=4
        )
        self._conn = conn
        try:
            cur = conn.cursor()
            cur.start_replication(
                slot_name=self.slot,
                decode=True,
                options={"format-version": "1", "include-lsn": "1"},
            )
            self.health.up(lost=False)
            self._ready.set()
            while not self._stop.is_set():
                msg = cur.read_message()
                if msg is None:
                    select.select([cur], [], [], 0.5)
                    continue
                payload = msg.payload
                text = payload.decode("utf-8") if isinstance(payload, bytes) else str(payload)
                transaction = json.loads(text)
                high, low = transaction["nextlsn"].split("/")
                end = (int(high, 16) << 32) + int(low, 16)
                events = parse_wal2json(text, source=self.name)
                if len(events) != len(transaction["change"]):
                    raise RuntimeError("unsupported wal2json change")
                for event in events:
                    event.raw = {**(event.raw or {}), "lsn": end}
                    self.ring.append(event)
                cur.send_feedback(flush_lsn=end)
        finally:
            self._ready.clear()
            _close_quietly(conn)
            self._conn = None


def split_table(table: str) -> tuple[str, str]:
    """`orders` is `public.orders`. `schema.table` keeps both parts."""
    parts = table.split(".")
    if len(parts) == 1:
        schema, name = "public", parts[0]
    elif len(parts) == 2:
        schema, name = parts
    else:
        raise ValueError(f"table name {table!r} is not schema.table")
    for part in (schema, name):
        if _IDENT.fullmatch(part) is None:
            raise ValueError(f"table name {table!r} is not an identifier")
    return schema, name


def same_table(entity: str, table: str) -> bool:
    """`orders` matches `orders` and `public.orders`."""
    if entity == table:
        return True
    left, right = entity.lower(), table.lower()
    if left == right:
        return True
    return "." not in right and left == "public." + right


def slot_name(name: str) -> str:
    digest = hashlib.sha1(name.encode()).hexdigest()[:12]
    return f"qa_mcp_{digest}"


def parse_wal2json(payload: str, *, source: str) -> list[ChangeEvent]:
    """wal2json v2 is one change object. v1 wraps changes in `change`."""
    try:
        body = json.loads(payload)
    except json.JSONDecodeError:
        return []
    if not isinstance(body, dict):
        return []
    changes = body.get("change")
    if isinstance(changes, list):
        parsed = [_wal_change(source, item) for item in changes if isinstance(item, dict)]
        return [event for event in parsed if event is not None]
    event = _wal_change(source, body)
    return [event] if event is not None else []


def _wal_change(source: str, body: dict[str, Any]) -> ChangeEvent | None:
    action = body.get("action", body.get("kind"))
    op = _OPS.get(str(action))
    table = body.get("table")
    if op is None or not isinstance(table, str) or not table:
        return None
    schema = body.get("schema") if isinstance(body.get("schema"), str) else "public"
    after = _wal_columns(body.get("columns"))
    if after is None:
        after = _named_values(body.get("columnnames"), body.get("columnvalues"))
    before = _wal_columns(body.get("identity"))
    if before is None:
        old = body.get("oldkeys")
        if isinstance(old, dict):
            before = _named_values(old.get("keynames"), old.get("keyvalues"))
    if op == "DELETE":
        before = before or after
        after = None
    return ChangeEvent(
        source=source,
        kind="db",
        entity=f"{schema}.{table}",
        op=op,
        before=before,
        after=after,
        ts=datetime.now(UTC),
        trace_id=_trace(after) or _trace(before),
        raw={"schema": schema, "table": table},
    )


def _wal_columns(value: object) -> dict[str, object] | None:
    if not isinstance(value, list):
        return None
    found: dict[str, object] = {}
    for item in value:
        if isinstance(item, dict) and isinstance(item.get("name"), str):
            found[item["name"]] = item.get("value")
    return found or None


def _named_values(names: object, values: object) -> dict[str, object] | None:
    if not isinstance(names, list) or not isinstance(values, list):
        return None
    return {str(name): values[index] for index, name in enumerate(names) if index < len(values)}


def _close_quietly(conn: Any) -> None:
    try:
        conn.close()
    except Exception:
        return


def _change(source: str, row: dict[str, Any]) -> ChangeEvent:
    after = _object(row["row_after"])
    before = _object(row["row_before"])
    schema = str(row.get("schema_name") or "public")
    table = str(row["tbl"])
    return ChangeEvent(
        source=source,
        kind="db",
        entity=f"{schema}.{table}",
        op=str(row["op"]),
        before=before,
        after=after,
        ts=_aware(row["ts"]),
        trace_id=_trace(after) or _trace(before),
        raw={"id": int(row["id"]), "schema": schema, "table": table},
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
