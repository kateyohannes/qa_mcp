from qa_mcp import __version__
from qa_mcp.server import health


def test_health() -> None:
    assert health() == {"status": "ok", "version": __version__}
