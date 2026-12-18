"""Locate project files from a name or a path."""

import os
import re
from pathlib import Path

from qa_mcp.ids import validate_group_id, validate_run_id, validate_service


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def reports_root() -> Path:
    """Report files live here. QA_MCP_REPORTS overrides the project reports directory."""
    configured = os.environ.get("QA_MCP_REPORTS", "").strip()
    root = Path(configured) if configured else project_root() / "reports"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _inside(root: Path, path: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()):
        raise ValueError("invalid path")
    return resolved


def run_dir(run_id: str) -> Path:
    """Directory for one run. The id must be 32 hex characters."""
    return _inside(reports_root(), reports_root() / validate_run_id(run_id))


def group_index_file(group_id: str) -> Path:
    """Index entry for one failure group. The id is the 16-hex signature."""
    root = reports_root() / "group-index"
    return _inside(root, root / f"{validate_group_id(group_id)}.json")


def evidence_file(run_id: str, evidence_id: str) -> Path:
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", evidence_id)
    if not name or name in {".", ".."}:
        raise ValueError("invalid evidence_id")
    directory = run_dir(run_id) / "evidence"
    return _inside(directory, directory / f"{name}.json")


def fuzz_file(service: str) -> Path:
    directory = reports_root() / "fuzz"
    return _inside(directory, directory / f"{validate_service(service)}.json")


def resolve_named_file(name: str, *relatives: str) -> Path:
    candidate = Path(name)
    if candidate.is_file():
        return candidate
    roots = (Path.cwd(), project_root())
    for root in roots:
        for relative in relatives:
            path = root / relative.format(name=name)
            if path.is_file():
                return path
    raise FileNotFoundError(name)
