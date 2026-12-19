"""Prune keeps live, baselined, and recent runs."""

import os
import sqlite3
from pathlib import Path

from qa_mcp.reports.prune import prune_reports


def test_prune_keeps_protected_runs(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("QA_MCP_DB", f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    database = tmp_path / "qa.db"
    with sqlite3.connect(database) as conn:
        conn.execute("CREATE TABLE perf_baselines (run_id TEXT)")
        conn.execute("CREATE TABLE runs (id TEXT, status TEXT)")
        conn.execute("INSERT INTO perf_baselines (run_id) VALUES (?)", ("b" * 32,))
        conn.execute("INSERT INTO runs (id, status) VALUES (?, 'running')", ("c" * 32,))
    reports = tmp_path / "reports"
    reports.mkdir(exist_ok=True)
    old = reports / ("a" * 32)
    kept = reports / ("b" * 32)
    running = reports / ("c" * 32)
    for path in (old, kept, running):
        path.mkdir()
        (path / "report.html").write_text("x", encoding="utf-8")
    os.utime(old, (1_000_000_000, 1_000_000_000))
    os.utime(kept, (1_000_000_000, 1_000_000_000))
    os.utime(running, (1_000_000_000, 1_000_000_000))
    (reports / "audit.jsonl").write_text("secret line\n", encoding="utf-8")
    preview = prune_reports(keep_days=1, keep_last=0, dry_run=True, root=reports)
    assert "a" * 32 in preview["deleted"]
    assert old.exists()
    done = prune_reports(keep_days=1, keep_last=0, root=reports)
    assert not old.exists()
    assert kept.exists()
    assert running.exists()
    assert "a" * 32 in done["deleted"]
    assert (reports / "audit.jsonl").read_text(encoding="utf-8") == ""


def test_prune_deletes_nothing_when_the_store_is_unreadable(tmp_path: Path, monkeypatch) -> None:
    # Postgres store that cannot be reached: protected runs are unknown, so keep everything.
    monkeypatch.setenv("QA_MCP_DB", "postgresql+asyncpg://qa:x@127.0.0.1:1/none")
    reports = tmp_path / "reports"
    old = reports / ("a" * 32)
    old.mkdir(parents=True)
    os.utime(old, (1_000_000_000, 1_000_000_000))
    result = prune_reports(keep_days=1, keep_last=0, root=reports)
    assert old.exists()
    assert result["deleted"] == []
    assert "unreadable" in str(result["skipped"])


def test_auto_prune_can_be_turned_off(monkeypatch) -> None:
    from qa_mcp.reports.prune import auto_prune

    monkeypatch.setenv("QA_MCP_RETENTION", "off")
    assert auto_prune() is None
