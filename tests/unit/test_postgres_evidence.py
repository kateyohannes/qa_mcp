"""Database evidence stays out of the application transaction."""

from datetime import UTC, datetime
from typing import Any

import pytest

from qa_mcp.config.models import Environment
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import Cursor
from qa_mcp.watchers.hub import Hub
from qa_mcp.watchers.postgres import (
    _AUDIT_FUNCTION,
    PostgresWatcher,
    _change,
    parse_wal2json,
    split_table,
)


def test_audit_function_writes_to_its_own_schema_and_swallows_errors() -> None:
    assert "SECURITY DEFINER" in _AUDIT_FUNCTION
    assert "SET search_path = pg_catalog" in _AUDIT_FUNCTION
    assert "INSERT INTO qa_audit.changes" in _AUDIT_FUNCTION
    assert "INSERT INTO qa_audit.failures" in _AUDIT_FUNCTION
    assert "EXCEPTION WHEN OTHERS" in _AUDIT_FUNCTION
    assert "INSERT INTO qa_audit (" not in _AUDIT_FUNCTION


def test_schema_qualified_table_names() -> None:
    assert split_table("orders") == ("public", "orders")
    assert split_table("billing.invoices") == ("billing", "invoices")
    with pytest.raises(ValueError):
        split_table("billing.invoices.extra")
    with pytest.raises(ValueError):
        split_table("bad-name")


def test_change_keeps_the_schema() -> None:
    event = _change(
        "pg_main",
        {
            "id": 4,
            "schema_name": "billing",
            "tbl": "invoices",
            "op": "INSERT",
            "row_before": None,
            "row_after": {"id": 4, "trace_id": "abc"},
            "ts": datetime(2026, 1, 1, tzinfo=UTC),
        },
    )
    assert event.entity == "billing.invoices"
    assert event.raw == {"id": 4, "schema": "billing", "table": "invoices"}
    assert event.trace_id == "abc"


def test_wal2json_keeps_schema_and_operation() -> None:
    payload = """
    {"action":"U","schema":"shop","table":"orders","columns":[{"name":"id","value":7}],
     "identity":[{"name":"id","value":7}]}
    """
    event = parse_wal2json(payload, source="pg")[0]
    assert event.entity == "shop.orders"
    assert event.op == "UPDATE"
    assert event.after == {"id": 7}
    assert event.before == {"id": 7}
    wrapped = (
        '{"change":[{"kind":"insert","schema":"public","table":"orders",'
        '"columnnames":["id"],"columnvalues":[1]}]}'
    )
    inserted = parse_wal2json(wrapped, source="pg")[0]
    assert inserted.entity == "public.orders"
    assert inserted.op == "INSERT"
    assert inserted.after == {"id": 1}


async def test_audit_failure_is_a_watcher_error() -> None:
    watcher = PostgresWatcher("pg", "postgresql://localhost/none", install_triggers=True)

    async def failures(_since: int) -> list[dict[str, object]]:
        return [{"message": "permission denied for schema qa_audit"}]

    watcher._failures_after = failures  # type: ignore[method-assign]
    cursor = Cursor(
        watcher="pg",
        position={"mode": "audit", "id": 0, "failure_id": 0, "entities": []},
    )
    with pytest.raises(RuntimeError, match="permission denied for schema qa_audit"):
        await watcher.collect(cursor, datetime.now(UTC))
    assert watcher.health.last_error is not None
    assert "permission denied" in watcher.health.last_error


async def test_read_only_disarms_a_cached_watcher(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[Any] = []

    class _Watcher:
        def __init__(self, name: str, url: str, *, install_triggers: bool) -> None:
            self.name = name
            self.url = url
            self.install_triggers = install_triggers
            self.disarmed = False
            created.append(self)

        async def disarm(self) -> None:
            self.install_triggers = False
            self.disarmed = True

        async def allow_triggers(self) -> None:
            self.install_triggers = True

    monkeypatch.setattr("qa_mcp.watchers.hub.PostgresWatcher", _Watcher)
    environment = Environment.model_validate(
        {
            "name": "local",
            "base_urls": {"order-svc": "http://127.0.0.1:9"},
            "connections": {
                "pg": {
                    "kind": "postgres",
                    "url": "postgresql://qa:secret@127.0.0.1:1/shop",
                    "read_only": False,
                }
            },
        }
    )
    hub = Hub()
    resolver = SecretResolver()
    first = await hub.open_postgres("pg", environment, resolver)
    assert first is created[0]
    assert first.install_triggers is True
    environment.connections["pg"].read_only = True
    second = await hub.open_postgres("pg", environment, resolver)
    assert second is first
    assert first.disarmed is True
    assert first.install_triggers is False
