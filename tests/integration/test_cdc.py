"""B6 end to end: a row change flows Postgres → Debezium → Kafka → `cdc` watcher → assertion.

Needs the test bed with the cdc profile:
    docker compose -f testbed/docker-compose.yml --profile cdc up -d && ./testbed/seed.sh
Skipped when Kafka Connect is not reachable on localhost:8083.
"""

import asyncio
import subprocess
import urllib.request
import uuid
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from qa_mcp.config.load import load_environment
from qa_mcp.config.models import Scenario
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.cdc import CdcWatcher

ROOT = Path(__file__).resolve().parents[2]
CONNECT = "http://localhost:8083"
PG = "postgresql://qa:qa-pg-Local-7731@localhost:5432/shop"
pytestmark = pytest.mark.integration


def _connect_up() -> bool:
    try:
        with urllib.request.urlopen(CONNECT + "/", timeout=2) as response:
            return response.status == 200
    except OSError:
        return False


@pytest.fixture(scope="module", autouse=True)
def _connector() -> None:
    if not _connect_up():
        pytest.skip("Kafka Connect (cdc profile) is not running on :8083")
    subprocess.run(
        [
            str(ROOT / "testbed/debezium/register.sh"),
            CONNECT,
            "qa-postgres",
            str(ROOT / "testbed/debezium/postgres-connector.json"),
        ],
        check=True,
        timeout=180,
    )


async def _until(watcher: CdcWatcher, cursor: object, predicate: object, limit_s: float) -> list:
    from qa_mcp.watchers.base import Cursor

    assert isinstance(cursor, Cursor)
    deadline = asyncio.get_running_loop().time() + limit_s
    while True:
        events = await watcher.collect(cursor, datetime.now(UTC))
        hits = [event for event in events if predicate(event)]  # type: ignore[operator]
        if hits or asyncio.get_running_loop().time() > deadline:
            return hits
        await asyncio.sleep(0.25)


async def test_insert_reaches_cdc_watcher_with_trace() -> None:
    watcher = CdcWatcher("pg_cdc", "localhost:19092", prefix="cdc", trace_column="trace_id")
    trace = uuid.uuid4().hex
    try:
        cursor = await watcher.arm(["orders"])
        with psycopg.connect(PG) as conn:
            conn.execute(
                "INSERT INTO orders (event_id, qty, status, trace_id) VALUES (4242, 1, 'cdc', %s)",
                (trace,),
            )
        hits = await _until(watcher, cursor, lambda e: e.trace_id == trace, 30)
        assert hits, "no Debezium event for the inserted row within 30s"
        event = hits[0]
        assert event.op == "INSERT"
        assert event.entity == "public.orders"
        assert (event.after or {}).get("event_id") == 4242
    finally:
        await watcher.close()


async def test_rows_before_arm_are_not_reported() -> None:
    watcher = CdcWatcher("pg_cdc", "localhost:19092", prefix="cdc", trace_column="trace_id")
    before = uuid.uuid4().hex
    try:
        await watcher.arm(["orders"])
        with psycopg.connect(PG) as conn:
            conn.execute(
                "INSERT INTO orders (event_id, qty, status, trace_id) VALUES (4243, 1, 'cdc', %s)",
                (before,),
            )
        await asyncio.sleep(5)
        cursor = await watcher.arm(["orders"])
        late = await _until(watcher, cursor, lambda e: e.trace_id == before, 3)
        assert late == []
    finally:
        await watcher.close()


async def test_scenario_asserts_order_insert_through_cdc() -> None:
    from qa_mcp.watchers.hub import close_hub
    from tests.integration.test_phase2 import _seed

    _seed([42])
    environment = load_environment("local")
    scenario = Scenario.model_validate(
        {
            "scenario": "cdc_purchase",
            "steps": [
                {
                    "name": "buy",
                    "call": "POST /orders",
                    "service": "order-svc",
                    "body": {"event_id": 42, "qty": 1},
                    "expect": {
                        "status": 201,
                        "db": [
                            {
                                "source": "pg_cdc",
                                "table": "orders",
                                "op": "INSERT",
                                "match": {"event_id": 42, "qty": 1},
                                "within": "30s",
                            }
                        ],
                    },
                }
            ],
        }
    )
    try:
        result = await execute_scenario(scenario, environment, SecretResolver())
    finally:
        await close_hub()
    buy = result.steps[0]
    assert result.ok, [(f.kind, f.detail) for f in buy.failures]
    assert buy.effects[0].expectation == "pg_cdc orders INSERT"
    assert len(buy.effects[0].matched) == 1
