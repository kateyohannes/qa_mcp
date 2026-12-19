from qa_mcp import __version__
from qa_mcp.server import health


def test_health() -> None:
    result = health()
    # The original contract is unchanged; production readiness only adds fields.
    assert result["status"] == "ok"
    assert result["version"] == __version__
    assert result["degraded"] == []
    assert isinstance(result["watchers"], dict)
    assert result["uptime_s"] >= 0
