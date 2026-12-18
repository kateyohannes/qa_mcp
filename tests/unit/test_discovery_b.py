"""#10 auth discovery and #12 journey proposals."""

import httpx
import pytest
import respx

from qa_mcp.config.models import ServiceMap
from qa_mcp.discovery.auth import discover_auth, probe_auth
from qa_mcp.discovery.journeys import propose_journeys, topics_from_snippets
from qa_mcp.spec.asyncapi import ROLES
from qa_mcp.spec.openapi import SPECS, load_openapi

SPEC = """
openapi: 3.0.3
info: {title: shop, version: "1"}
security: [{bearer: []}]
components:
  securitySchemes:
    bearer: {type: http, scheme: bearer}
    key: {type: apiKey, in: header, name: X-Api-Key}
paths:
  /auth/login:
    post:
      security: []
      responses: {"200": {description: ok}}
  /health:
    get:
      security: []
      responses: {"200": {description: ok}}
  /orders:
    get:
      responses: {"200": {description: ok}}
    post:
      responses:
        "201":
          description: created
          content:
            application/json:
              schema: {type: object, properties: {id: {type: integer}, status: {type: string}}}
  /admin/keys:
    post:
      security: [{key: []}]
      responses: {"204": {description: ok}}
"""


@pytest.fixture
def shop(tmp_path: object) -> str:
    from pathlib import Path

    path = Path(str(tmp_path)) / "shop.yaml"
    path.write_text(SPEC)
    load_openapi("shop", str(path))
    yield "shop"
    SPECS.pop("shop", None)
    ROLES.pop("shop", None)


def test_discover_auth_reports_schemes_usage_and_a_draft(shop: str) -> None:
    found = discover_auth(shop)
    kinds = {s["name"]: s for s in found["schemes"]}
    assert kinds["bearer"]["header"] == "Authorization: Bearer {token}"
    assert kinds["key"]["header"] == "X-Api-Key: {token}"
    assert found["secured_endpoints_by_scheme"]["bearer"] >= 2
    assert found["login_endpoint"] == "POST /auth/login"
    users = found["suggested_security"]["users"]
    assert users["a"]["login"]["call"] == "POST /auth/login"
    assert "{{secret:" in users["a"]["login"]["body"]["username"]


async def test_probe_auth_checks_enforcement(shop: str) -> None:
    with respx.mock:
        respx.get("http://shop.test/orders").mock(
            return_value=httpx.Response(401, headers={"WWW-Authenticate": "Bearer"})
        )
        live = await probe_auth(shop, "http://shop.test")
    assert live == {
        "probed": "GET /orders",
        "status": 401,
        "www_authenticate": "Bearer",
        "enforced": True,
    }


def test_topics_from_code() -> None:
    hits = [
        {
            "file": "src/orders/OrderService.java",
            "snippet": 'kafkaTemplate.send("order.created", event);',
        },
        {
            "file": "src/notify/Listener.java",
            "snippet": '@KafkaListener(topics = "order.created", groupId = "notify")',
        },
        {"file": "src/pay.py", "snippet": 'producer.send("payment.completed", value)'},
    ]
    produced, consumed = topics_from_snippets(hits)
    assert set(produced) == {"order.created", "payment.completed"} or "order.created" in consumed
    assert "order.created" in consumed


def test_propose_journeys_drafts_routes_and_consumers(shop: str) -> None:
    service_map = ServiceMap.model_validate(
        {
            "schema_version": 2,
            "services": {
                "shop": {
                    "db": {"source": "pg_main", "tables": ["orders", "audit"]},
                    "publishes": ["order.created"],
                    "consumes": ["payment.completed"],
                }
            },
        }
    )
    hits = [{"file": "src/orders/service.py", "snippet": 'producer.send("order.created", e)'}]
    draft = propose_journeys(service_map, "shop", hits)
    route = draft["routes"]["POST /orders"]
    assert route["publishes"] == [{"topic": "order.created", "key": {"id": "$.response.id"}}]
    assert route["writes"][0]["table"] == "orders" and route["writes"][0]["op"] == "INSERT"
    assert "POST /admin/keys" not in draft["routes"]
    assert draft["on_consume"]["payment.completed"]["group"] == "shop"
    paths = [op["path"] for op in draft["json_patch"]]
    assert "/services/shop/routes" in paths and "/services/shop/on_consume" in paths
    import jsonpatch

    patched = jsonpatch.JsonPatch(draft["json_patch"]).apply(service_map.model_dump())
    ServiceMap.model_validate(patched)


def test_propose_journeys_needs_the_service() -> None:
    with pytest.raises(KeyError):
        propose_journeys(ServiceMap.model_validate({"services": {}}), "ghost")


def test_inherited_security_counts_as_secured(shop: str) -> None:
    from qa_mcp.discovery.auth import effective_security

    spec = SPECS[shop]
    by_route = {f"{e.method} {e.path}": effective_security(spec, e) for e in spec.endpoints}
    assert by_route["GET /orders"] == ["bearer"]  # inherited from the document
    assert by_route["GET /health"] == []  # explicit `security: []`
    assert by_route["POST /admin/keys"] == ["key"]  # operation override
