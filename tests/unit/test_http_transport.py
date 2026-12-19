"""The HTTP transport refuses weak config and every request without the bearer token."""

import httpx
import pytest
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route

from qa_mcp.http_transport import BearerAuth, HttpConfigError, settings

TOKEN = "t" * 32


def _app() -> BearerAuth:
    async def hello(_request: object) -> PlainTextResponse:
        return PlainTextResponse("ok")

    return BearerAuth(Starlette(routes=[Route("/mcp", hello, methods=["GET", "POST"])]), TOKEN)


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN}, {"X-Token": TOKEN}],
)
async def test_requests_without_the_token_get_401(headers: dict[str, str]) -> None:
    transport = httpx.ASGITransport(app=_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/mcp", headers=headers)
    assert response.status_code == 401
    assert response.headers["www-authenticate"].startswith("Bearer")


async def test_the_right_token_passes() -> None:
    transport = httpx.ASGITransport(app=_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/mcp", headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200


def test_short_or_missing_token_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("QA_MCP_HTTP_TOKEN", raising=False)
    with pytest.raises(HttpConfigError):
        settings()
    monkeypatch.setenv("QA_MCP_HTTP_TOKEN", "short")
    with pytest.raises(HttpConfigError):
        settings()


def test_defaults_bind_loopback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_HTTP_TOKEN", TOKEN)
    monkeypatch.delenv("QA_MCP_HTTP_HOST", raising=False)
    monkeypatch.delenv("QA_MCP_HTTP_PORT", raising=False)
    assert settings() == ("127.0.0.1", 8765, TOKEN)
