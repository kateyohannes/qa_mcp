"""Every tool reads your project's service map, not the bundled demo map."""

from pathlib import Path

import pytest

MAP = """schema_version: 2
services:
  cart-svc:
    container: shop-cart-1
repos:
  cart:
    url: git@example.com:shop/cart.git
    local_path: ../cart-repo
"""


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "shop" / "qa"
    root.mkdir(parents=True)
    (root / "service-map.yaml").write_text(MAP)
    (tmp_path / "shop" / "cart-repo").mkdir()
    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(root))
    return root


def test_map_path_prefers_the_config_root(project: Path) -> None:
    from qa_mcp.config.load import service_map_path

    assert service_map_path() == (project / "service-map.yaml").resolve()


def test_without_config_roots_the_example_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    from qa_mcp.config.load import service_map_path

    monkeypatch.delenv("QA_MCP_CONFIG_ROOTS", raising=False)
    assert service_map_path().parts[-2:] == ("examples", "service-map.yaml")


def test_get_service_map_and_evidence_use_it(project: Path) -> None:
    from qa_mcp.analysis.evidence import service_map_view

    assert service_map_view()["services"] == ["cart-svc"]


def test_load_test_samples_the_project_containers(project: Path) -> None:
    from qa_mcp.config.load import load_service_map
    from qa_mcp.perf.runner import _containers

    assert _containers(load_service_map()) == ["shop-cart-1"]
    assert _containers(None) == []


def test_repos_resolve_next_to_the_map(project: Path) -> None:
    from qa_mcp.discovery.scan import _mapped_repo

    assert _mapped_repo("cart") == (project.parent / "cart-repo").resolve()


def test_gitwatch_defaults_to_it(project: Path) -> None:
    from qa_mcp.gitwatch.patch import _map_path

    assert _map_path(None) == (project / "service-map.yaml").resolve()
