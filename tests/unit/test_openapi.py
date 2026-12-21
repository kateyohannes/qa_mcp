import json
from pathlib import Path

from qa_mcp.spec.openapi import SPECS, describe_endpoint, list_endpoints, load_openapi

ROOT = Path(__file__).resolve().parents[2]


def test_resolves_refs_and_matches_paths() -> None:
    SPECS.pop("shop", None)
    result = load_openapi("shop", str(ROOT / "tests/fixtures/shop-openapi.yaml"))
    assert result["endpoints"] == 2
    loaded = SPECS["shop"]
    endpoint = loaded.find("GET", "/orders/123")
    assert endpoint is not None
    assert endpoint.operation_id == "getOrder"
    created = loaded.find("POST", "/orders")
    assert created is not None
    assert "$ref" not in json.dumps(created.responses)
    errors = loaded.check_response("POST", "/orders", 201, {"status": "created"})
    assert errors
    assert any("id" in error for error in errors)
    assert loaded.check_response("POST", "/orders", 201, {"id": 1, "status": "created"}) == []


def test_openapi_31_uses_draft_2020() -> None:
    SPECS.pop("shop31", None)
    load_openapi("shop31", str(ROOT / "tests/fixtures/shop-openapi-31.yaml"))
    loaded = SPECS["shop31"]
    assert loaded.version.startswith("3.1")
    errors = loaded.check_response("POST", "/orders", 201, {"status": "created"})
    assert any("id" in error for error in errors)


def test_list_and_describe_are_bounded() -> None:
    lines = list_endpoints("shop")
    assert any(line.startswith("GET /orders/") for line in lines["endpoints"])
    described = describe_endpoint("shop", "GET", "/orders/{id}")
    assert described["operation_id"] == "getOrder"
    assert "params" in described


def test_bound_spec_treats_localhost_and_loopback_as_one_host() -> None:
    from qa_mcp.spec.openapi import _under

    assert _under("http://127.0.0.1:8001/openapi.json", "http://localhost:8001")
    assert _under("http://localhost:8001/api/openapi.json", "http://localhost:8001/api/")
    assert not _under("http://127.0.0.1:8002/openapi.json", "http://localhost:8001")
    assert not _under("https://localhost:8001/openapi.json", "http://localhost:8001")
    assert not _under("http://localhost:8001/apiv2/openapi.json", "http://localhost:8001/api")
    assert not _under("http://evil.test:8001/openapi.json", "http://localhost:8001")
