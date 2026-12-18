"""A run records the commit of the code under test, not qa-mcp's own."""

import subprocess
from pathlib import Path

from qa_mcp.config.models import Environment
from qa_mcp.engine.runs import _git_sha


def _repo(path: Path) -> str:
    path.mkdir(parents=True)
    run = lambda *args: subprocess.run(  # noqa: E731
        ["git", *args], cwd=path, check=True, capture_output=True, text=True
    )
    run("init", "-q")
    (path / "f").write_text("x")
    run("add", "f")
    run("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "c")
    return run("rev-parse", "--short", "HEAD").stdout.strip()


def _env(**extra: object) -> Environment:
    return Environment.model_validate({"name": "e", "base_urls": {}, "connections": {}, **extra})


def test_sha_comes_from_the_suite_repo(tmp_path: Path) -> None:
    sha = _repo(tmp_path / "shop")
    (tmp_path / "shop" / "qa" / "suites").mkdir(parents=True)
    suite = tmp_path / "shop" / "qa" / "suites" / "smoke.yaml"
    assert _git_sha(_env(), suite) == sha


def test_git_repo_wins(tmp_path: Path) -> None:
    sha = _repo(tmp_path / "service")
    assert _git_sha(_env(git_repo=str(tmp_path / "service")), tmp_path / "x.yaml") == sha


def test_no_repo_is_none(tmp_path: Path) -> None:
    assert _git_sha(_env(), tmp_path / "suite.yaml") is None
    assert _git_sha(_env(), None) is None
