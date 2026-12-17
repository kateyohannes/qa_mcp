"""Locate project files from a name or a path."""

from pathlib import Path


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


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
