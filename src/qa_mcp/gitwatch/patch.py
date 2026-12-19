"""Propose a service-map patch and apply it only after a person confirms."""

import difflib
import json
import os
import re
import subprocess
import uuid
from pathlib import Path
from typing import Any

import jsonpatch
import yaml

from qa_mcp.config.load import service_map_path
from qa_mcp.config.validate import validate_service_map_text
from qa_mcp.paths import reports_root

Pending = dict[str, Any]


def propose_map_patch(
    service: str,
    json_patch: str | list[dict[str, Any]],
    rationale: str,
    map_path: str | None = None,
    sha: str = "",
) -> dict[str, Any]:
    """Validate a JSON Patch and store it. Does not modify the map."""
    path = _map_path(map_path)
    original = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(original, dict):
        raise ValueError("service map must be a mapping")
    ops = _ops(json_patch)
    try:
        patched = jsonpatch.JsonPatch(ops).apply(original)
    except Exception as exc:
        raise ValueError(f"json patch failed: {exc}") from exc
    if not isinstance(patched, dict):
        raise ValueError("patched service map must be a mapping")
    rendered = yaml.safe_dump(patched, sort_keys=False)
    result = validate_service_map_text(rendered)
    if not result["ok"]:
        return {"ok": False, "errors": result["errors"]}
    before = yaml.safe_dump(original, sort_keys=False)
    patch_id = uuid.uuid4().hex
    record: Pending = {
        "id": patch_id,
        "service": service,
        "rationale": rationale,
        "sha": sha,
        "map_path": str(path),
        "patch": ops,
    }
    destination = _pending_dir() / f"{patch_id}.json"
    destination.write_text(json.dumps(record, indent=2), encoding="utf-8")
    diff = "".join(
        difflib.unified_diff(
            before.splitlines(keepends=True),
            rendered.splitlines(keepends=True),
            fromfile=path.name,
            tofile=path.name,
        )
    )
    return {"ok": True, "patch_id": patch_id, "diff": diff, "rationale": rationale}


def apply_map_patch(patch_id: str, approval_id: str | None = None) -> dict[str, Any]:
    """Apply a stored patch after a person has approved this patch id."""
    from qa_mcp.approvals import _for_tool, consume_sync, request_sync

    try:
        _load_pending(patch_id)
    except (KeyError, ValueError) as exc:
        return {"ok": False, "error": f"patch {patch_id!r} not found: {exc}"}
    try:
        granted = consume_sync("apply_map_patch", patch_id, approval_id)
    except PermissionError as exc:
        return {"ok": False, "error": str(exc)}
    if not granted:
        return _for_tool(request_sync("apply_map_patch", patch_id, approval_id))
    record = _load_pending(patch_id)
    path = Path(str(record["map_path"]))
    original = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(original, dict):
        raise ValueError("service map must be a mapping")
    patched = jsonpatch.JsonPatch(record["patch"]).apply(original)
    if not isinstance(patched, dict):
        raise ValueError("patched service map must be a mapping")
    service = str(record["service"])
    sha = str(record.get("sha") or "")
    services = patched.get("services")
    if sha and isinstance(services, dict) and isinstance(services.get(service), dict):
        services[service]["last_analyzed_sha"] = sha
    rendered = yaml.safe_dump(patched, sort_keys=False)
    result = validate_service_map_text(rendered)
    if not result["ok"]:
        return {"ok": False, "errors": result["errors"]}
    path.write_text(rendered, encoding="utf-8")
    message = f"service-map: {service} {sha or 'update'}"
    _commit(path, message, granted)
    pending = _pending_dir() / f"{patch_id}.json"
    pending.unlink(missing_ok=True)
    return {"ok": True, "map_path": str(path), "sha": sha, "committed": message}


def _ops(patch: str | list[dict[str, Any]]) -> list[dict[str, Any]]:
    loaded: object = json.loads(patch) if isinstance(patch, str) else patch
    if not isinstance(loaded, list):
        raise ValueError("json patch must be a list of operations")
    return [item for item in loaded if isinstance(item, dict)]


def _map_path(map_path: str | None) -> Path:
    return service_map_path(map_path)


_PATCH_ID = re.compile(r"^[0-9a-f]{8,64}$")


def _pending_dir() -> Path:
    directory = reports_root() / "map-patches"
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _load_pending(patch_id: str) -> Pending:
    if not _PATCH_ID.fullmatch(patch_id):
        raise ValueError("invalid patch_id")
    path = _pending_dir() / f"{patch_id}.json"
    if not path.is_file():
        raise KeyError(f"unknown patch {patch_id}")
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("patch record is not a mapping")
    return loaded


def _commit(path: Path, message: str, approved_by: str) -> None:
    root = subprocess.run(
        ["git", "-C", str(path.parent), "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
        check=False,
    )
    if root.returncode != 0:
        raise RuntimeError(root.stderr.strip() or "map file is not in a git repo")
    env = os.environ.copy()
    env["GIT_AUTHOR_NAME"] = approved_by
    env["GIT_AUTHOR_EMAIL"] = "qa-mcp@localhost"
    env["GIT_COMMITTER_NAME"] = approved_by
    env["GIT_COMMITTER_EMAIL"] = "qa-mcp@localhost"
    repo = root.stdout.strip()
    add = subprocess.run(
        ["git", "-C", repo, "add", "--", str(path)],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    if add.returncode != 0:
        raise RuntimeError(add.stderr.strip() or "git add failed")
    commit = subprocess.run(
        ["git", "-C", repo, "commit", "-m", message],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    if commit.returncode != 0:
        raise RuntimeError(commit.stderr.strip() or "git commit failed")
