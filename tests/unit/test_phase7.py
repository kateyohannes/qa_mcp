"""Phase 7: flaky labels, safety guards, cache, and memory."""

from pathlib import Path

import pytest

from qa_mcp.analysis.flaky import flaky_label, label_groups
from qa_mcp.config.load import load_environment
from qa_mcp.engine.suite import expand_suite, load_suite
from qa_mcp.isolation import ephemeral_project, namespace
from qa_mcp.ops.metrics import render_metrics
from qa_mcp.ops.soak import memory_grew
from qa_mcp.runner.step import shared_client
from qa_mcp.safety import probe_decision
from qa_mcp.server import health
from qa_mcp.spec.openapi import SPECS, load_openapi


def test_same_sha_flips_are_flaky_and_cross_sha_flips_are_not() -> None:
    same = [(index % 2 == 0, "abc") for index in range(6)]
    label = flaky_label(same)
    assert label is not None
    assert label["flaky"] is True
    assert flaky_label([(True, "abc"), (False, "def")]) is None
    groups = label_groups(
        [{"group_id": "g", "title": "buy", "count": 1, "scenarios": ["buy"]}],
        {"buy": label or {}},
    )
    assert groups[0]["flaky"] is True


def test_environment_urls_and_read_only_posts_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        load_environment("https://evil.example/env.yaml")
    scenario = tmp_path / "buy.yaml"
    scenario.write_text(
        "scenario: buy\nsteps:\n  - {name: buy, call: 'POST /orders'}\nteardown: []\n",
        encoding="utf-8",
    )
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        f"suite: ro\ninclude:\n  paths: ['{scenario.name}']\nread_only: true\n",
        encoding="utf-8",
    )
    spec, path = load_suite(str(suite))
    with pytest.raises(ValueError, match="GET only"):
        expand_suite(spec, path)


def test_namespaced_suite_requires_teardown(tmp_path: Path) -> None:
    scenario = tmp_path / "buy.yaml"
    scenario.write_text(
        "scenario: buy\nsteps:\n  - {name: buy, call: 'POST /orders'}\n",
        encoding="utf-8",
    )
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        "suite: ns\ninclude:\n  paths: ['buy.yaml']\ndata_strategy: namespaced\n",
        encoding="utf-8",
    )
    spec, path = load_suite(str(suite))
    with pytest.raises(ValueError, match="teardown"):
        expand_suite(spec, path)


def test_namespace_differs_by_worker() -> None:
    assert namespace("abcdef123", "worker-1") != namespace("abcdef123", "worker-2")
    assert ephemeral_project("abcdef123").startswith("qa")


def test_schema_validators_are_compiled_once() -> None:
    source = str(Path(__file__).resolve().parents[2] / "examples" / "service-map.yaml")
    del source
    SPECS.clear()
    spec_path = Path(__file__).resolve().parents[1] / "fixtures"
    spec_path.mkdir(exist_ok=True)
    document = spec_path / "tiny-openapi.yaml"
    document.write_text(
        "openapi: '3.0.0'\ninfo: {title: t, version: '1'}\npaths:\n"
        "  /health:\n    get:\n      responses:\n        '200': {description: ok}\n",
        encoding="utf-8",
    )
    first = load_openapi("tiny", str(document))
    second = load_openapi("tiny", str(document))
    assert first.get("cached") is not True
    assert second["cached"] is True
    assert b"qa_schema_cache_total" in render_metrics()


def test_shared_client_is_reused() -> None:
    assert shared_client("lab") is shared_client("lab")


def test_memory_limit_and_probe_and_audit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert memory_grew([100, 100, 105]) is False
    assert memory_grew([100, 100, 120]) is True
    assert probe_decision(True, strict=True) == "refuse"
    assert probe_decision(False, strict=True) == "ok"
    audit = tmp_path / "audit.jsonl"
    monkeypatch.setenv("QA_MCP_AUDIT", str(audit))
    assert health()["status"] == "ok"
    assert "health" in audit.read_text(encoding="utf-8")
