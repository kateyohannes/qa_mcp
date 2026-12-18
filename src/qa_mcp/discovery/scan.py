"""Depth-limited repo scan. Returns a file tree and wiring snippets, never whole files."""

import re
from pathlib import Path
from typing import Any

import yaml

from qa_mcp.paths import default_config_file, project_root, sandbox_roots
from qa_mcp.secrets.redact import REDACTOR

_MAX_DEPTH = 6
_MAX_TREE = 400
_MAX_HITS = 200
_MAX_BYTES = 200_000


def scan_repo(repo: str, path_glob: str | None = None) -> dict[str, Any]:
    root = _repo_root(repo)
    if not root.is_dir():
        raise FileNotFoundError(repo)
    patterns = _patterns()
    tree: list[str] = []
    hits: list[dict[str, Any]] = []
    for path in _files(root):
        relative = path.relative_to(root).as_posix()
        if path_glob and not Path(relative).match(path_glob) and path_glob not in relative:
            continue
        if len(tree) < _MAX_TREE:
            tree.append(relative)
        if len(hits) >= _MAX_HITS or path.stat().st_size > _MAX_BYTES:
            continue
        hits.extend(_hits(path, relative, patterns, _MAX_HITS - len(hits)))
    return {
        "repo": str(root),
        "tree": tree,
        "tree_truncated": len(tree) >= _MAX_TREE,
        "hits": hits,
        "hits_truncated": len(hits) >= _MAX_HITS,
    }


def wiring_regexes() -> list[re.Pattern[str]]:
    found: list[re.Pattern[str]] = []
    for expressions in _patterns().values():
        found.extend(expressions)
    return found


def _patterns() -> dict[str, list[re.Pattern[str]]]:
    path = default_config_file("wiring_patterns.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    compiled: dict[str, list[re.Pattern[str]]] = {}
    if not isinstance(loaded, dict):
        return compiled
    for name, expressions in loaded.items():
        if not isinstance(expressions, list):
            continue
        compiled[str(name)] = [re.compile(item) for item in expressions if isinstance(item, str)]
    return compiled


def _files(root: Path) -> list[Path]:
    found: list[Path] = []

    def walk(directory: Path, depth: int) -> None:
        if depth > _MAX_DEPTH:
            return
        try:
            children = sorted(directory.iterdir(), key=lambda item: item.name)
        except OSError:
            return
        for child in children:
            if child.name.startswith(".git"):
                continue
            if child.is_dir():
                walk(child, depth + 1)
            elif child.is_file():
                found.append(child)

    walk(root, 0)
    return found


def _hits(
    path: Path, relative: str, patterns: dict[str, list[re.Pattern[str]]], limit: int
) -> list[dict[str, Any]]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []
    hits: list[dict[str, Any]] = []
    for number, line in enumerate(lines, start=1):
        kind = _kind(line, patterns)
        if kind is None:
            continue
        start = max(0, number - 4)
        end = min(len(lines), number + 3)
        snippet = "\n".join(lines[start:end])
        hits.append(
            {
                "file": relative,
                "line": number,
                "kind": kind,
                "snippet": REDACTOR.scrub(snippet)[:600],
            }
        )
        if len(hits) >= limit:
            break
    return hits


def _repo_root(repo: str) -> Path:
    mapped = _mapped_repo(repo)
    if mapped is not None:
        return mapped
    candidate = Path(repo).expanduser()
    if not candidate.is_absolute():
        candidate = project_root() / candidate
    resolved = candidate.resolve()
    for root in sandbox_roots():
        if resolved.is_relative_to(root):
            return resolved
    raise ValueError("repo is not a service-map repos key")


def _mapped_repo(name: str) -> Path | None:
    if "/" in name or "\\" in name or name.startswith("."):
        return None
    from qa_mcp.config.load import service_map_path

    try:
        path = service_map_path()
    except (OSError, ValueError):
        return None
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    repos = loaded.get("repos") if isinstance(loaded, dict) else None
    if not isinstance(repos, dict) or name not in repos:
        return None
    entry = repos[name]
    local = entry.get("local_path") if isinstance(entry, dict) else None
    if not isinstance(local, str):
        return None
    from qa_mcp.config.load import repo_path
    from qa_mcp.paths import config_roots

    resolved = repo_path(local, path)
    if any(path.is_relative_to(root) for root in config_roots()):
        # A map in your own QA folder is the allowlist: you review it, and patches need approval.
        return resolved
    allowed = [project_root(), *sandbox_roots()]
    if not any(resolved.is_relative_to(root) for root in allowed):
        raise ValueError("mapped repo is outside the project")
    return resolved


def _kind(line: str, patterns: dict[str, list[re.Pattern[str]]]) -> str | None:
    for name, expressions in patterns.items():
        if any(expression.search(line) for expression in expressions):
            return name
    return None
