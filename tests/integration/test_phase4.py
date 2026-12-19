"""Phase 4: the purchase suite passes, and one bug becomes one failure group."""

import os
from pathlib import Path

import pytest

from qa_mcp.analysis.evidence import load_evidence, load_groups
from qa_mcp.engine.runs import Engine
from qa_mcp.server import run_scenario
from qa_mcp.spec.openapi import load_openapi
from qa_mcp.store.db import Store
from tests.integration.test_bug_matrix import _recreate
from tests.integration.test_phase2 import _seed

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration


def _copies(directory: Path, count: int) -> None:
    source = (ROOT / "examples/scenarios/ticket_purchase.yaml").read_text(encoding="utf-8")
    scenarios = directory / "scenarios"
    scenarios.mkdir()
    for index in range(count):
        text = source.replace("event_id: 42", f"event_id: {1000 + index}")
        text = text.replace("scenario: ticket_purchase", f"scenario: ticket_{index}")
        (scenarios / f"ticket_{index}.yaml").write_text(text, encoding="utf-8")
    (directory / "suite.yaml").write_text(
        "suite: payment_down\ninclude:\n  paths: ['scenarios/*.yaml']\n"
        "concurrency: 10\ntimeout_per_scenario: 120s\n",
        encoding="utf-8",
    )


async def test_purchase_suite_passes() -> None:
    await _recreate(None)
    _seed([42])
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    for name in ("ticket_invalid", "ticket_sold_out", "ticket_duplicate", "ticket_purchase"):
        result = await run_scenario("local", f"examples/scenarios/{name}.yaml")
        assert result["ok"] is True, result
    duplicate = await run_scenario("local", "examples/scenarios/ticket_duplicate.yaml")
    excerpts = [step["response_excerpt"] for step in duplicate["steps"]]
    assert excerpts[0]
    assert excerpts[0] == excerpts[1]


async def test_payment_down_is_one_group(tmp_path: Path) -> None:
    await _recreate("BUG_PAYMENT_NO_CONSUME")
    previous = os.environ.get("QA_MCP_SANDBOX_ROOTS")
    os.environ["QA_MCP_SANDBOX_ROOTS"] = str(tmp_path)
    try:
        _copies(tmp_path, 50)
        _seed([1000 + index for index in range(50)])
        engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"))
        load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
        load_openapi("payment-svc", "http://127.0.0.1:8002/openapi.json")
        started = await engine.start(
            str(tmp_path / "suite.yaml"),
            "local",
            "test",
        )
        await engine.wait(started["run_id"])
        snapshot = await engine.status(started["run_id"])
        assert snapshot["failed"] == 50
        groups = load_groups(started["run_id"])
        assert len(groups) == 1
        title = str(groups[0]["title"])
        assert "payment-svc" in title
        assert int(groups[0]["count"]) == 50
        evidence_id = str(groups[0]["example_evidence_ids"][0])
        evidence = load_evidence(started["run_id"], evidence_id)
        assert evidence is not None
        unmet = [item["expectation"] for item in evidence["expectations"] if not item["met"]]
        assert any("consumed_by payment-svc" in str(item) for item in unmet)
        assert any(item.get("near_misses") for item in evidence["expectations"])
        assert evidence["logs"]["payment-svc"]
        assert any("payment-svc" in flow for flow in evidence["related_flow"])
    finally:
        if previous is None:
            os.environ.pop("QA_MCP_SANDBOX_ROOTS", None)
        else:
            os.environ["QA_MCP_SANDBOX_ROOTS"] = previous
        await _recreate(None)
