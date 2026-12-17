"""Build the change set an AI is allowed to review."""

import subprocess
from pathlib import Path
from typing import Any

import yaml

from qa_mcp.config.models import ServiceMap
from qa_mcp.gitwatch.classify import classify_range
from qa_mcp.paths import project_root, resolve_named_file


def get_changes_for_review(
    service: str = "all",
    map_path: str = "examples/service-map.yaml",
    target_sha: str = "HEAD",
) -> dict[str, Any]:
    path = resolve_named_file(map_path, "examples/service-map.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    service_map = ServiceMap.model_validate(loaded)
    changes: list[dict[str, Any]] = []
    for repo_name, repo in _repos(service_map, path):
        _fetch(repo)
        for old, owners in _ranges(service_map, repo_name):
            if not old:
                continue
            batch = classify_range(repo, service_map, old, target_sha)
            if service != "all":
                batch = [item for item in batch if item["service"] == service]
            else:
                batch = [
                    item
                    for item in batch
                    if item["service"] in owners or item["service"] == "_unmapped"
                ]
            changes.extend(batch)
    lines = sum(_lines(item) for item in changes)
    return {
        "changes": changes,
        "lines": lines,
        "truncated": lines > 2000,
    }


def _repos(service_map: ServiceMap, map_path: Path) -> list[tuple[str, Path]]:
    if service_map.repos:
        found: list[tuple[str, Path]] = []
        for name, repo in service_map.repos.items():
            local = Path(repo.local_path).expanduser()
            if not local.is_absolute():
                local = project_root() / local
            found.append((name, local))
        return found
    return [("", map_path.parent)]


def _ranges(service_map: ServiceMap, repo_name: str) -> list[tuple[str, set[str]]]:
    grouped: dict[str, set[str]] = {}
    for name, entry in service_map.services.items():
        if repo_name and entry.repo not in {None, repo_name}:
            continue
        if entry.last_analyzed_sha:
            grouped.setdefault(entry.last_analyzed_sha, set()).add(name)
    if not grouped:
        return []
    return [(sha, names) for sha, names in grouped.items()]


def _fetch(repo: Path) -> None:
    subprocess.run(
        ["git", "-C", str(repo), "fetch", "--quiet"],
        capture_output=True,
        text=True,
        check=False,
    )


def _lines(change: dict[str, Any]) -> int:
    items = change.get("ai_review_items")
    if not isinstance(items, list):
        return 0
    return sum(str(item.get("hunks") or "").count("\n") for item in items if isinstance(item, dict))
