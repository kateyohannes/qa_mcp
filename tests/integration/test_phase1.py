"""Phase 1 checks against the local test bed."""

import os
import subprocess
import time
import urllib.request
from pathlib import Path

import pytest

from qa_mcp.server import load_openapi, run_scenario

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration


def _wait_for_order() -> None:
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8001/health", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.3)
    raise AssertionError("order-svc did not become healthy")


def _recreate_order(bug: bool) -> None:
    env = os.environ.copy()
    env["BUG_WRONG_SCHEMA"] = "1" if bug else "0"
    subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            "testbed/docker-compose.yml",
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            "order-svc",
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )
    _wait_for_order()


async def test_phase1_load_openapi_and_ticket_purchase() -> None:
    from tests.integration.test_phase2 import _seed

    _seed([42])
    loaded = load_openapi("order-svc", "http://localhost:8001/openapi.json")
    assert loaded["endpoints"] >= 4
    result = await run_scenario("local", "examples/scenarios/ticket_purchase.yaml")
    assert result["ok"] is True, result
    assert len(result["steps"]) == 3
    assert all(step["trace_id"] for step in result["steps"])


async def test_phase1_wrong_schema_names_id() -> None:
    from tests.integration.test_phase2 import _seed

    _seed([42])
    _recreate_order(True)
    try:
        result = await run_scenario("local", "examples/scenarios/ticket_purchase.yaml")
    finally:
        _recreate_order(False)
    buy = next(step for step in result["steps"] if step["name"] == "buy")
    assert buy["ok"] is False
    assert any(
        failure["kind"] == "schema" and "id" in failure["detail"] for failure in buy["failures"]
    )
