"""Delete old run directories and rotate the audit log."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from qa_mcp.ids import RUN_ID
from qa_mcp.paths import reports_root
from qa_mcp.store.db import Store, default_db_url


def prune_reports(
    *,
    keep_days: int = 14,
    keep_last: int = 50,
    dry_run: bool = False,
    root: Path | None = None,
) -> dict[str, object]:
    """Keep recent runs. Never delete a protected run. Rotate audit.jsonl."""
    directory = root or reports_root()
    protected = _protected(directory)
    runs = _runs(directory)
    runs.sort(key=lambda item: item.stat().st_mtime, reverse=True)
    cutoff = datetime.now(UTC).timestamp() - keep_days * 86400
    keep = {path.name for path in runs[:keep_last]}
    keep.update(path.name for path in runs if path.stat().st_mtime >= cutoff)
    keep.update(protected)
    deleted: list[str] = []
    for path in runs:
        if path.name in keep:
            continue
        deleted.append(path.name)
        if not dry_run:
            _rmtree(path)
    rotated = _rotate_audit(directory, dry_run=dry_run)
    return {"deleted": deleted, "kept": sorted(keep), "dry_run": dry_run, "audit": rotated}


def _runs(directory: Path) -> list[Path]:
    if not directory.is_dir():
        return []
    return [path for path in directory.iterdir() if path.is_dir() and RUN_ID.fullmatch(path.name)]


def _protected(directory: Path) -> set[str]:
    found: set[str] = set()
    found.update(_baseline_runs())
    found.update(_open_runs())
    patches = directory / "map-patches"
    if patches.is_dir():
        for path in patches.glob("*.json"):
            text = path.read_text(encoding="utf-8")
            found.update(RUN_ID.findall(text))
    return found


def _baseline_runs() -> set[str]:
    try:
        store = Store(default_db_url())
    except Exception:
        return set()
    return _ids_from_sql(store, "SELECT run_id FROM perf_baselines")


def _open_runs() -> set[str]:
    try:
        store = Store(default_db_url())
    except Exception:
        return set()
    return _ids_from_sql(store, "SELECT id FROM runs WHERE status IN ('queued', 'running')")


def _ids_from_sql(store: Store, sql: str) -> set[str]:
    # The store is async. A short sync read avoids pulling a loop into the CLI.
    import sqlite3

    url = store.url
    if not url.startswith("sqlite"):
        return set()
    path = url.split("///", 1)[-1]
    if not Path(path).is_file():
        return set()
    with sqlite3.connect(path) as conn:
        try:
            rows = conn.execute(sql).fetchall()
        except sqlite3.OperationalError:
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
