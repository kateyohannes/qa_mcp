"""Keep unit tests off Redis and the real reports directory."""

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def isolate_unit_environment(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if request.node.get_closest_marker("integration") or request.node.get_closest_marker("oracle"):
        return
    reports = tmp_path / "reports"
    reports.mkdir()
    monkeypatch.setenv("QA_MCP_QUEUE", "memory")
    monkeypatch.setenv("QA_MCP_REPORTS", str(reports))
    monkeypatch.setenv("QA_MCP_AUDIT", str(reports / "audit.jsonl"))
    monkeypatch.setenv("QA_MCP_ALLOW_EXAMPLES", "1")
    monkeypatch.setenv("QA_MCP_SANDBOX_ROOTS", str(tmp_path))
    monkeypatch.delenv("QA_MCP_CONFIG_ROOTS", raising=False)
    monkeypatch.delenv("QA_MCP_EXECUTION", raising=False)
