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
