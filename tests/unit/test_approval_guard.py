"""readiness warns when Claude Code deny rules for the approval CLI are missing."""

import json
from pathlib import Path

import pytest

from qa_mcp import approval_guard


def _write(path: Path, deny: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"permissions": {"deny": deny}}))


@pytest.fixture(autouse=True)
def _isolated_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    monkeypatch.delenv("CLAUDE_PROJECT_DIR", raising=False)
    monkeypatch.setattr(approval_guard.sys, "platform", "win32")  # skip managed settings


def test_missing_rules_are_reported(tmp_path: Path) -> None:
    result = approval_guard.check(tmp_path / "project")
    assert result["ok"] is False
    assert result["missing"] == ["Bash(qa-mcp-cli approve:*)", "Bash(qa-mcp-cli pending:*)"]


def test_rules_split_across_files_count(tmp_path: Path) -> None:
    _write(tmp_path / "home/.claude/settings.json", ["Bash(qa-mcp-cli approve:*)"])
    _write(tmp_path / "project/.claude/settings.json", ["Bash(uv run qa-mcp-cli pending:*)"])
    result = approval_guard.check(tmp_path / "project")
    assert result["ok"] is True
    assert len(result["found_in"]) == 2


def test_allow_rules_and_broken_files_do_not_count(tmp_path: Path) -> None:
    home = tmp_path / "home/.claude/settings.json"
    home.parent.mkdir(parents=True)
    home.write_text(json.dumps({"permissions": {"allow": ["Bash(qa-mcp-cli approve:*)"]}}))
    (tmp_path / "project/.claude").mkdir(parents=True)
    (tmp_path / "project/.claude/settings.json").write_text("{not json")
    assert approval_guard.check(tmp_path / "project")["ok"] is False
