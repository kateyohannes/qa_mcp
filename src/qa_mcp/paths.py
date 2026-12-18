"""Locate project files from a name or a path."""

import os
from pathlib import Path


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def reports_root() -> Path:
    """Report files live here. QA_MCP_REPORTS overrides the project reports directory."""
    configured = os.environ.get("QA_MCP_REPORTS", "").strip()
    root = Path(configured) if configured else project_root() / "reports"
    root.mkdir(parents=True, exist_ok=True)
    return root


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
