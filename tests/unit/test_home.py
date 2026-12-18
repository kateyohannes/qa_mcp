"""qa-mcp's home works from a checkout, QA_MCP_HOME, or an installed wheel."""

from pathlib import Path

import pytest

from qa_mcp import paths


def test_checkout_is_the_home_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QA_MCP_HOME", raising=False)
    assert (paths.project_root() / "pyproject.toml").is_file()


def test_qa_mcp_home_wins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_HOME", str(tmp_path / "home"))
    assert paths.project_root() == (tmp_path / "home").resolve()


@pytest.mark.parametrize("broad", ["/", "~"])
def test_broad_home_is_refused(broad: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_HOME", broad)
    with pytest.raises(ValueError, match="too broad"):
        paths.project_root()


def test_installed_wheel_uses_dot_qa_mcp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    site = tmp_path / "venv/lib/python3.12/site-packages/qa_mcp"
    site.mkdir(parents=True)
    monkeypatch.delenv("QA_MCP_HOME", raising=False)
    monkeypatch.setattr(paths, "__file__", str(site / "paths.py"))
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "user")
    assert paths.project_root() == tmp_path / "user" / ".qa-mcp"


def test_bundled_rules_and_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_HOME", str(tmp_path))
    bundled = paths.default_config_file("classifier_rules.yaml")
    assert bundled.is_file() and "defaults" in bundled.parts
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "classifier_rules.yaml").write_text("[]")
    assert (
        paths.default_config_file("classifier_rules.yaml")
        == tmp_path / "config/classifier_rules.yaml"
    )
