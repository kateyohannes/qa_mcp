import re
from pathlib import Path

import httpx
import respx

from qa_mcp.config.models import Step
from qa_mcp.runner.step import client, execute_step
from qa_mcp.spec.openapi import SPECS, load_openapi

TRACEPARENT = re.compile(r"00-[0-9a-f]{32}-[0-9a-f]{16}-01")
FIXTURE = Path(__file__).resolve().parents[2] / "tests/fixtures/shop-openapi.yaml"


def _secret(alias: str) -> str:
    raise AssertionError(alias)


async def test_status_mismatch() -> None:
    step = Step.model_validate({"name": "buy", "call": "POST /orders", "expect": {"status": 201}})
    with respx.mock:
        respx.post("http://order.test/orders").mock(return_value=httpx.Response(400, json={}))
        async with client() as http:
            result = await execute_step(
                step,
                base_url="http://order.test",
                context={},
                client=http,
                spec=None,
                secret=_secret,
            )
    assert any(failure.kind == "status" for failure in result.failures)


async def test_schema_reports_missing_field() -> None:
    load_openapi("shop", str(FIXTURE))
    spec = SPECS["shop"]
    step = Step.model_validate(
        {"name": "buy", "call": "POST /orders", "expect": {"status": 201, "schema": True}}
    )
    with respx.mock:
        respx.post("http://order.test/orders").mock(
            return_value=httpx.Response(201, json={"status": "created"})
        )
        async with client() as http:
            result = await execute_step(
                step,
                base_url="http://order.test",
                context={},
                client=http,
                spec=spec,
                secret=_secret,
            )
    schema_failures = [failure for failure in result.failures if failure.kind == "schema"]
    assert schema_failures
    assert any("id" in failure.detail for failure in schema_failures)


async def test_extraction_feeds_the_next_header() -> None:
    login = Step.model_validate(
        {
            "name": "login",
            "call": "POST /auth/login",
            "extract": {"token": "$.access_token"},
        }
    )
    buy = Step.model_validate(
        {
            "name": "buy",
            "call": "POST /orders",
            "headers": {"Authorization": "Bearer {{token}}"},
        }
    )
    context: dict[str, object] = {}
    with respx.mock:
        respx.post("http://order.test/auth/login").mock(
            return_value=httpx.Response(200, json={"access_token": "tok"})
        )
        buy_route = respx.post("http://order.test/orders").mock(
            return_value=httpx.Response(201, json={"id": 7})
        )
        async with client() as http:
            first = await execute_step(
                login,
                base_url="http://order.test",
                context=context,
                client=http,
                spec=None,
                secret=_secret,
            )
            second = await execute_step(
                buy,
                base_url="http://order.test",
                context=context,
                client=http,
                spec=None,
                secret=_secret,
            )
    assert first.ok
    assert second.ok
    assert buy_route.calls.last.request.headers["authorization"] == "Bearer tok"
    assert second.request.headers["Authorization"] == "***"


async def test_undefined_template_names_the_variable() -> None:
    step = Step.model_validate({"name": "buy", "call": "POST /{{missing}}"})
    async with client() as http:
        result = await execute_step(
            step,
            base_url="http://order.test",
            context={},
            client=http,
            spec=None,
            secret=_secret,
        )
    assert result.failures[0].kind == "error"
    assert "missing" in result.failures[0].detail


async def test_traceparent_is_well_formed() -> None:
    step = Step.model_validate({"name": "buy", "call": "POST /orders"})
    with respx.mock:
        route = respx.post("http://order.test/orders").mock(
            return_value=httpx.Response(201, json={})
        )
        async with client() as http:
            result = await execute_step(
                step,
                base_url="http://order.test",
                context={},
                client=http,
                spec=None,
                secret=_secret,
            )
    header = route.calls.last.request.headers["traceparent"]
    assert TRACEPARENT.fullmatch(header)
    assert result.trace_id == header.split("-")[1]
