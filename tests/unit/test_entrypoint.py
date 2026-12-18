"""The `qa-mcp` script must resolve to a callable that starts the server."""

import importlib
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_every_project_script_resolves_to_a_callable() -> None:
    scripts = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["scripts"]
    assert "qa-mcp" in scripts
    for name, target in scripts.items():
        module, _, attr = target.partition(":")
        fn = getattr(importlib.import_module(module), attr, None)
        assert callable(fn), f"{name} -> {target} is not callable"


def test_main_runs_the_server(monkeypatch: object) -> None:
    import qa_mcp.server as server

    called: list[bool] = []
    monkeypatch.setattr(server.mcp, "run", lambda *a, **k: called.append(True))  # type: ignore[attr-defined]
    server.main()
    assert called == [True]
