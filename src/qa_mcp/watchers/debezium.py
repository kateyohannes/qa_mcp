"""Map a Debezium envelope onto a ChangeEvent. The same shape is used for Oracle and Postgres."""

from datetime import UTC, datetime
from typing import Any

from qa_mcp.watchers.base import ChangeEvent

_OPS = {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "READ"}


def parse_debezium(message: dict[str, Any], *, source: str = "debezium") -> ChangeEvent:
    body = message["payload"] if isinstance(message.get("payload"), dict) else message
    if not isinstance(body, dict):
        raise ValueError("debezium message is not an object")
    op = _OPS.get(str(body.get("op")), str(body.get("op") or "unknown").upper())
    source_field = body.get("source")
    origin: dict[str, Any] = source_field if isinstance(source_field, dict) else {}
    table = str(origin.get("table") or body.get("table") or "")
    stamp = body.get("ts_ms")
    if stamp is None:
        stamp = origin.get("ts_ms")
    ts_ms = stamp or 0
    when = datetime.fromtimestamp(float(ts_ms) / 1000, tz=UTC)
    before = body.get("before") if isinstance(body.get("before"), dict) else None
    after = body.get("after") if isinstance(body.get("after"), dict) else None
    return ChangeEvent(
        source=source,
        kind="db",
        entity=table,
        op=op,
        before=before,
        after=after,
        ts=when,
        raw={"op": body.get("op"), "table": table},
    )
