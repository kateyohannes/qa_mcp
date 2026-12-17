"""Map a git diff onto services and classify each file."""

import re
import subprocess
from pathlib import Path
from typing import Any

import pathspec
import yaml

from qa_mcp.config.models import ServiceMap
from qa_mcp.discovery.scan import wiring_regexes
from qa_mcp.ext.contracts import asyncapi_breaking, openapi_breaking
from qa_mcp.paths import project_root

_BRACE = re.compile(r"\{([^{}]+)\}")
_TABLE = re.compile(
    r"(?i)\b(CREATE|ALTER|DROP)\s+TABLE\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?([A-Za-z_][\w.]*)"
)
_ENV_NAME = re.compile(r"^([A-Z][A-Z0-9_]*)=", re.MULTILINE)
_HUNK_CAP = 2000


def classify_range(repo: Path, service_map: ServiceMap, old: str, new: str) -> list[dict[str, Any]]:
    changes = _name_status(repo, old, new)
    by_service: dict[str, list[dict[str, Any]]] = {}
    for change in changes:
        path = str(change["path"])
        owners = _owners(service_map, path)
        if change.get("old_path"):
            owners = _unique(owners + _owners(service_map, str(change["old_path"])))
        hunk = _hunk(repo, old, new, path)
        action = _action(path, hunk)
        detail = _auto_detail(repo, old, new, path, action, service_map)
        for owner in owners or ["_unmapped"]:
            by_service.setdefault(owner, []).append(
                {**change, "action": action, "hunk": hunk, "detail": detail}
            )
    sha_range = f"{old}..{new}"
    return [_changeset(service, sha_range, files) for service, files in sorted(by_service.items())]


def endpoint_diff(old_text: str, new_text: str) -> dict[str, list[str]]:
    old_ops = _operations(old_text)
    new_ops = _operations(new_text)
    old_keys = set(old_ops)
    new_keys = set(new_ops)
    added = sorted(f"{method} {path}" for method, path in new_keys - old_keys)
    removed = sorted(f"{method} {path}" for method, path in old_keys - new_keys)
    changed: list[str] = []
    for key in old_keys & new_keys:
        if old_ops[key] != new_ops[key]:
            changed.append(f"{key[0]} {key[1]}")
    return {"added": added, "removed": removed, "changed": sorted(changed)}


def migration_tables(text: str) -> dict[str, list[str]]:
    added: list[str] = []
    removed: list[str] = []
    for kind, name in _TABLE.findall(text):
        if kind.upper() == "DROP":
            removed.append(name)
        elif kind.upper() == "CREATE":
            added.append(name)
    return {"tables_added": added, "tables_removed": removed}


def env_names(old_text: str, new_text: str) -> dict[str, list[str]]:
    old = set(_ENV_NAME.findall(old_text))
    new = set(_ENV_NAME.findall(new_text))
    return {"added": sorted(new - old), "removed": sorted(old - new)}


def infra_diff(old_text: str, new_text: str) -> dict[str, Any]:
    old = _compose(old_text)
    new = _compose(new_text)
    return {
        "containers_added": sorted(set(new) - set(old)),
        "containers_removed": sorted(set(old) - set(new)),
        "ports_changed": sorted(name for name in set(old) & set(new) if old[name] != new[name]),
    }


def _changeset(service: str, sha_range: str, files: list[dict[str, Any]]) -> dict[str, Any]:
    auto: list[dict[str, Any]] = []
    review: list[dict[str, Any]] = []
    skipped = 0
    lines = 0
    renames: list[dict[str, str]] = []
    touched: list[str] = []
    for item in files:
        path = str(item["path"])
        touched.append(path)
        if item.get("status") == "rename":
            renames.append({"old": str(item.get("old_path")), "new": path})
        action = str(item["action"])
        if action == "ai_review":
            hunk = str(item.get("hunk") or "")
            if lines + hunk.count("\n") > _HUNK_CAP and review:
                continue
            lines += hunk.count("\n")
            review.append({"file": path, "hunks": hunk[:8000]})
        elif action.startswith("auto_"):
            auto.append({"file": path, "action": action, "detail": item.get("detail") or {}})
        else:
            skipped += 1
    return {
        "service": service,
        "sha_range": sha_range,
        "auto_changes": auto,
        "ai_review_items": review,
        "skipped": skipped,
        "touched": touched,
        "renames": renames,
    }


def _owners(service_map: ServiceMap, path: str) -> list[str]:
    owners: list[str] = []
    for name, entry in service_map.services.items():
        if _matches(path, entry.paths):
            owners.append(name)
    for name, library in service_map.libraries.items():
        if not _matches(path, library.paths):
            continue
        for service, spec in service_map.services.items():
            if name in spec.depends_on:
                owners.append(service)
    return _unique(owners)


def _matches(path: str, globs: list[str]) -> bool:
    if not globs:
        return False
    expanded: list[str] = []
    for pattern in globs:
        expanded.extend(_expand(pattern))
    spec = pathspec.PathSpec.from_lines("gitignore", expanded)
    return spec.match_file(path)


def _expand(pattern: str) -> list[str]:
    match = _BRACE.search(pattern)
    if match is None:
        return [pattern]
    found: list[str] = []
    for option in match.group(1).split(","):
        replaced = pattern[: match.start()] + option + pattern[match.end() :]
        found.extend(_expand(replaced))
    return found


def _action(path: str, hunk: str) -> str:
    rules = _rules()
    changed_lines = []
    for line in hunk.splitlines():
        if line.startswith(("+++", "---")) or not line.startswith(("+", "-")):
            continue
        changed_lines.append(line[1:])
    changed = "\n".join(changed_lines)
    for rule in rules:
        if not _matches(path, [str(rule.get("match") or "")]):
            continue
        if rule.get("grep") == "wiring_patterns":
            if any(expression.search(changed) for expression in wiring_regexes()):
                return str(rule.get("action") or "ai_review")
            continue
        return str(rule.get("action") or "skip")
    return "ai_review"


def _rules() -> list[dict[str, Any]]:
    loaded = yaml.safe_load(
        (project_root() / "config" / "classifier_rules.yaml").read_text(encoding="utf-8")
    )
    if not isinstance(loaded, list):
        return []
    return [item for item in loaded if isinstance(item, dict)]


def _auto_detail(
    repo: Path, old: str, new: str, path: str, action: str, service_map: ServiceMap
) -> dict[str, Any]:
    if action == "auto_openapi":
        old_text = _show(repo, old, path)
        new_text = _show(repo, new, path)
        detail = endpoint_diff(old_text, new_text)
        detail["breaking"] = openapi_breaking(_document(old_text), _document(new_text))
        return detail
    if action == "auto_migration":
        return migration_tables(_show(repo, new, path))
    if action == "auto_infra":
        return infra_diff(_show(repo, old, path), _show(repo, new, path))
    if action == "auto_env_names":
        return env_names(_show(repo, old, path), _show(repo, new, path))
    if action == "auto_asyncapi":
        breaks = asyncapi_breaking(
            _document(_show(repo, old, path)), _document(_show(repo, new, path))
        )
        return {"file": path, "breaking": breaks, "consumers": _consumers(service_map, breaks)}
    return {}


def _document(text: str) -> dict[str, Any]:
    if not text.strip():
        return {}
    try:
        loaded = yaml.safe_load(text)
    except yaml.YAMLError:
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _consumers(service_map: ServiceMap, breaks: list[str]) -> list[str]:
    channels = {_channel(item) for item in breaks}
    names: list[str] = []
    for channel in sorted(channels):
        for name, entry in service_map.services.items():
            if channel in entry.consumes and name not in names:
                names.append(name)
    return names


def _channel(finding: str) -> str:
    if finding.startswith("removed channel "):
        return finding.removeprefix("removed channel ").split(" ", 1)[0]
    return finding.split(" ", 1)[0]


def _name_status(repo: Path, old: str, new: str) -> list[dict[str, str]]:
    completed = subprocess.run(
        ["git", "-C", str(repo), "diff", "-M", "--name-status", f"{old}..{new}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError(completed.stderr.strip() or "git diff failed")
    found: list[dict[str, str]] = []
    for line in completed.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        status = parts[0]
        if status.startswith("R") or status.startswith("C"):
            found.append({"status": "rename", "old_path": parts[1], "path": parts[-1]})
        elif status.startswith("D"):
            found.append({"status": "delete", "path": parts[1]})
        elif status.startswith("A"):
            found.append({"status": "add", "path": parts[1]})
        else:
            found.append({"status": "modify", "path": parts[1]})
    return found


def _hunk(repo: Path, old: str, new: str, path: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repo), "diff", "-M", "-U20", f"{old}..{new}", "--", path],
        capture_output=True,
        text=True,
        check=False,
    )
    return completed.stdout


def _show(repo: Path, sha: str, path: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repo), "show", f"{sha}:{path}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        return ""
    return completed.stdout


def _operations(text: str) -> dict[tuple[str, str], str]:
    loaded = yaml.safe_load(text) if text.strip() else None
    paths = loaded.get("paths") if isinstance(loaded, dict) else None
    found: dict[tuple[str, str], str] = {}
    if not isinstance(paths, dict):
        return found
    for path, item in paths.items():
        if not isinstance(item, dict):
            continue
        for method, operation in item.items():
            if method.lower() not in {"get", "post", "put", "patch", "delete", "head", "options"}:
                continue
            found[(method.upper(), str(path))] = yaml.safe_dump(operation, sort_keys=True)
    return found


def _compose(text: str) -> dict[str, str]:
    loaded = yaml.safe_load(text) if text.strip() else None
    services = loaded.get("services") if isinstance(loaded, dict) else None
    found: dict[str, str] = {}
    if not isinstance(services, dict):
        return found
    for name, spec in services.items():
        ports = ""
        health = False
        if isinstance(spec, dict):
            ports = yaml.safe_dump(spec.get("ports") or [], sort_keys=True)
            health = "healthcheck" in spec
        found[str(name)] = f"{ports}|{health}"
    return found


def _unique(names: list[str]) -> list[str]:
    found: list[str] = []
    for name in names:
        if name not in found:
            found.append(name)
    return found
