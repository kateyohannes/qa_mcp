"""Delete old run directories and rotate the audit log."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from qa_mcp.ids import RUN_ID
from qa_mcp.paths import reports_root
from qa_mcp.store.db import default_db_url


def prune_reports(
    *,
    keep_days: int = 14,
    keep_last: int = 50,
    dry_run: bool = False,
    root: Path | None = None,
) -> dict[str, object]:
    """Keep recent runs. Never delete a protected run. Rotate audit.jsonl.

    If the run store cannot be read, protected runs are unknown, so nothing is deleted
    (`skipped` says why) and only the audit log is rotated.
    """
    directory = root or reports_root()
    protected = _protected(directory)
    runs = _runs(directory)
    runs.sort(key=lambda item: item.stat().st_mtime, reverse=True)
    cutoff = datetime.now(UTC).timestamp() - keep_days * 86400
    keep = {path.name for path in runs[:keep_last]}
    keep.update(path.name for path in runs if path.stat().st_mtime >= cutoff)
    deleted: list[str] = []
    result: dict[str, object] = {"dry_run": dry_run}
    if isinstance(protected, str):
        keep.update(path.name for path in runs)
        result["skipped"] = protected
    else:
        keep.update(protected)
        for path in runs:
            if path.name in keep:
                continue
            deleted.append(path.name)
            if not dry_run:
                _rmtree(path)
    rotated = _rotate_audit(directory, dry_run=dry_run)
    result.update({"deleted": deleted, "kept": sorted(keep), "audit": rotated})
    return result


def auto_prune() -> dict[str, object] | None:
    """Retention at server start. `QA_MCP_RETENTION=off` disables it.

    Defaults are generous (30 days, last 200 runs) so an upgrade never surprises anyone;
    `QA_MCP_RETENTION_DAYS` and `QA_MCP_RETENTION_KEEP_LAST` change them.
    """
    if os.environ.get("QA_MCP_RETENTION", "on").lower() in {"off", "0", "false", "no"}:
        return None
    days = int(os.environ.get("QA_MCP_RETENTION_DAYS", "30"))
    last = int(os.environ.get("QA_MCP_RETENTION_KEEP_LAST", "200"))
    return prune_reports(keep_days=days, keep_last=last)


def _runs(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return [path for path in directory.iterdir() if path.is_dir() and RUN_ID.fullmatch(path.name)]


def _protected(directory: Path) -> set[str] | str:
    """Run ids that must stay, or an error string when the store could not be read."""
    found: set[str] = set()
    url = default_db_url()
    for sql in (
        "SELECT run_id FROM perf_baselines",
        "SELECT id FROM runs WHERE status IN ('queued', 'running')",
    ):
        ids = _ids_from_sql(url, sql)
        if isinstance(ids, str):
            return ids
        found.update(ids)
    patches = directory / "map-patches"
    if patches.is_dir():
        for path in patches.glob("*.json"):
            text = path.read_text(encoding="utf-8")
            found.update(RUN_ID.findall(text))
    return found


def _ids_from_sql(url: str, sql: str) -> set[str] | str:
    """Sync read of the run store (SQLite or Postgres). A missing table is an empty set."""
    try:
        if url.startswith("sqlite"):
            return _sqlite_ids(url, sql)
        if url.startswith("postgresql"):
            return _postgres_ids(url, sql)
    except Exception as exc:
        return f"run store unreadable: {type(exc).__name__}"
    return f"run store not supported for prune: {url.split(':', 1)[0]}"


def _sqlite_ids(url: str, sql: str) -> set[str]:
    import sqlite3

    path = url.split("///", 1)[-1]
    if not Path(path).is_file():
        return set()
    with sqlite3.connect(path) as conn:
        try:
            rows = conn.execute(sql).fetchall()
        except sqlite3.OperationalError:
            return set()
    return {str(row[0]) for row in rows if row and row[0]}


def _postgres_ids(url: str, sql: str) -> set[str]:
    import psycopg

    plain = "postgresql://" + url.split("://", 1)[1]
    with psycopg.connect(plain, connect_timeout=5) as conn:
        try:
            rows = conn.execute(sql).fetchall()
        except psycopg.errors.UndefinedTable:
            return set()
    return {str(row[0]) for row in rows if row and row[0]}


def _rotate_audit(directory: Path, *, dry_run: bool) -> list[str]:
    source = directory / "audit.jsonl"
    removed: list[str] = []
    if source.is_file() and source.stat().st_size:
        stamp = datetime.now(UTC).strftime("%Y%m%d")
        target = directory / f"audit-{stamp}.jsonl"
        if not dry_run:
            with target.open("a", encoding="utf-8") as handle:
                handle.write(source.read_text(encoding="utf-8"))
            source.write_text("", encoding="utf-8")
        removed.append(target.name)
    cutoff = datetime.now(UTC) - timedelta(days=30)
    for path in directory.glob("audit-*.jsonl"):
        digits = path.stem.removeprefix("audit-")
        try:
            written = datetime.strptime(digits, "%Y%m%d").replace(tzinfo=UTC)
        except ValueError:
            continue
        if written < cutoff:
            removed.append(path.name)
            if not dry_run:
                path.unlink()
    return removed


def _rmtree(path: Path) -> None:
    for child in path.rglob("*"):
        if child.is_file() or child.is_symlink():
            child.unlink()
    for child in sorted(path.rglob("*"), reverse=True):
        if child.is_dir():
            child.rmdir()
    path.rmdir()
