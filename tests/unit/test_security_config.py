"""Security checks follow the environment, not a hardcoded demo API."""

import json
from pathlib import Path

import httpx
import pytest
import respx

from qa_mcp.ext.security import run_security_checks
from qa_mcp.spec.openapi import SPECS, load_openapi


async def test_missing_security_section_is_explicit(tmp_path: Path) -> None:
    env = tmp_path / "env.yaml"
    env.write_text(
        "name: lab\nbase_urls: {order-svc: http://sec.test}\nconnections: {}\n",
        encoding="utf-8",
    )
    result = await run_security_checks("order-svc", str(env))
    assert result["status"] == "not_configured"


async def test_three_secured_endpoints_are_probed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    document = {
        "openapi": "3.0.3",
        "info": {"title": "shop", "version": "1"},
        "paths": {
            "/a": {"get": {"security": [{"b": []}], "responses": {"401": {"description": "no"}}}},
            "/b": {"get": {"security": [{"b": []}], "responses": {"401": {"description": "no"}}}},
            "/c": {"post": {"security": [{"b": []}], "responses": {"401": {"description": "no"}}}},
            "/health": {"get": {"responses": {"200": {"description": "ok"}}}},
        },
    }
    spec = tmp_path / "openapi.json"
    spec.write_text(json.dumps(document), encoding="utf-8")
    monkeypatch.setenv("MISSING_TOKEN", "probe-token")
    SPECS.pop("shop", None)
    load_openapi("shop", str(spec))
    env = tmp_path / "env.yaml"
    env.write_text(
        "name: lab\nbase_urls: {shop: http://sec.test}\nconnections: {}\n"
        "security:\n  users:\n    a: {token: env:MISSING_TOKEN}\n",
        encoding="utf-8",
    )
    seen: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(401)

    with respx.mock:
        respx.route(host="sec.test").mock(side_effect=respond)
        result = await run_security_checks("shop", str(env))
    probed = {path for path in seen if path in {"/a", "/b", "/c"}}
    assert probed == {"/a", "/b", "/c"}
    assert "/health" not in seen
    assert result["ok"] is True
