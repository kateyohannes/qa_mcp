"""A backend whose extra is not installed fails with the install command."""

import pytest

from qa_mcp import optional


def test_installed_module_passes() -> None:
    optional.need("json")


def test_missing_extra_names_the_install_command(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(optional.EXTRAS, "qa_mcp_not_installed", "nats")
    with pytest.raises(optional.MissingExtra, match=r"uv sync --extra nats"):
        optional.need("qa_mcp_not_installed")
