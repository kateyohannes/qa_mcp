"""Config and spec loaders refuse paths outside their allowlists."""

from pathlib import Path

import pytest

from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.discovery.scan import scan_repo
from qa_mcp.spec.openapi import load_openapi


def test_environment_names_reject_paths_and_urls() -> None:
    with pytest.raises(ValueError):
        load_environment("/etc/passwd")
    with pytest.raises(ValueError):
        load_environment("../examples/environments/local.yaml")
    with pytest.raises(ValueError):
        load_environment("https://evil.example/env.yaml")
    assert load_environment("local").name == "local"


def test_scenario_symlink_cannot_leave_the_sandbox(tmp_path: Path) -> None:
    link = tmp_path / "escape.yaml"
    link.symlink_to("/etc/passwd")
    with pytest.raises(ValueError):
        load_scenario(str(link))


def test_spec_sources_must_be_a_base_url_or_a_project_file() -> None:
    with pytest.raises(ValueError):
        load_openapi("shop", "file:///etc/passwd")
    with pytest.raises(ValueError):
        load_openapi("shop", "http://evil.example/openapi.json")
    with pytest.raises(ValueError):
        load_openapi("shop", "/etc/passwd")


def test_scan_repo_rejects_a_raw_path() -> None:
    with pytest.raises(ValueError):
        scan_repo("/etc")
