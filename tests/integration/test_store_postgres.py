"""qa-mcp's run store on Postgres (QA_MCP_DB=postgresql+asyncpg://...), the setup for several
workers or servers sharing results. Needs the testbed and `qa_store` (testbed/seed.sh)."""

import asyncio
import os
import uuid

import pytest

from qa_mcp.engine import runs
from qa_mcp.store.db import Store

pytestmark = pytest.mark.integration

URL = os.environ.get(
    "QA_MCP_TEST_PG_STORE", "postgresql+asyncpg://qa:qa-pg-Local-7731@localhost:5432/qa_store"
)


async def test_postgres_store_round_trip_and_single_finish() -> None:
    store = Store(URL)
    try:
        await store.ping()
    except Exception as exc:  # pragma: no cover - environment
        pytest.skip(f"postgres store not reachable: {exc}")
    await store.init()
    await store.init()  # idempotent (migrations use IF NOT EXISTS)
    run_id = uuid.uuid4().hex
    await store.create_run(
        run_id, suite="s", env="e", total=1, triggered_by="t", git_sha=None, owner=runs.OWNER
    )
    await store.add_scenario(
        scenario_id=f"{run_id}:0",
        run_id=run_id,
        scenario="buy",
        ok=False,
        duration_ms=1.5,
        worker="w",
        error="infra: kafka down",
        steps=[{"name": "s", "ok": False, "failures": [{"kind": "infra", "detail": "x"}]}],
    )
    # Two finishers race; exactly one wins (conditional UPDATE).
    wins = await asyncio.gather(
        store.claim_finish(run_id, "error"), Store(URL).claim_finish(run_id, "failed")
    )
    assert sorted(wins) == [False, True]
    run = await store.get_run(run_id)
    assert run["started_at"].tzinfo is not None and run["finished_at"] is not None
    rows = await store.scenarios(run_id)
    assert rows[0]["error"] == "infra: kafka down"
    await store.engine.dispose()
