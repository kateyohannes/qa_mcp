"""#6 generic probes and #7 several Postgres databases on one server."""

from datetime import UTC, datetime

import httpx
import pytest
import respx

from qa_mcp.config.models import Environment, Expect, ProbeExpect, ServiceMap, Step
from qa_mcp.journey.planner import plan
from qa_mcp.journey.run import watch_list
from qa_mcp.runner.models import RedactedRequest, StepResult
from qa_mcp.runner.probe import check_http, check_rows, run_probes
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.hub import source_name, with_database


def test_probe_shape_is_validated() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        ProbeExpect(name="x", connection="c")
    with pytest.raises(ValueError, match="read-only"):
        ProbeExpect(name="x", connection="c", sql="DELETE FROM orders")
    ProbeExpect(name="x", connection="c", sql="  with t as (select 1) select * from t")


def test_check_http_and_rows() -> None:
    probe = ProbeExpect(
        name="es",
        connection="es",
        http={"path": "/orders/_doc/7"},
        status=200,
        expect={"$._source.status": "{{ status }}"},
    )
    ctx = {"status": "paid"}
    assert check_http(probe, 404, {}, ctx, str)[0] is False
    ok, why = check_http(probe, 200, {"_source": {"status": "created"}}, ctx, str)
    assert not ok and "'created' ≠ 'paid'" in why
    assert check_http(probe, 200, {"_source": {"status": "paid"}}, ctx, str)[0]
    sql = ProbeExpect(
        name="ch", connection="pg", sql="select * from t", rows=1, expect={"TOTAL": 90}
    )
    assert check_rows(sql, [], {}, str)[0] is False
    assert check_rows(sql, [{"total": 90}], {}, str)[0]
    assert check_rows(sql, [{"total": 91}], {}, str)[1] == "TOTAL: 91 ≠ 90"


async def test_http_probe_polls_until_ready_and_sends_secret_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ES_TOKEN", "probe-token-123456")
    environment = Environment.model_validate(
        {
            "name": "t",
            "base_urls": {},
            "secrets": {"es_token": "env:ES_TOKEN"},
            "connections": {
                "search": {
                    "kind": "http",
                    "url": "http://es.test",
                    "options": {"headers": {"Authorization": "Bearer {{secret:es_token}}"}},
                }
            },
        }
    )
    probe = ProbeExpect(
        name="indexed",
        connection="search",
        http={"path": "/orders/_doc/{{ id }}"},
        status=200,
        expect={"$.found": True},
        within="3s",
    )
    result = StepResult(name="s", ok=True, request=RedactedRequest(method="POST", url="/"))
    with respx.mock:
        route = respx.get("http://es.test/orders/_doc/7").mock(
            side_effect=[
                httpx.Response(404, json={"found": False}),
                httpx.Response(200, json={"found": True}),
            ]
        )
        await run_probes(
            [probe], environment, SecretResolver(), {"id": 7}, str, result, interval=0.01
        )
    assert result.ok and result.effects[0].expectation == "probe indexed"
    assert route.calls[0].request.headers["Authorization"] == "Bearer probe-token-123456"
    assert route.call_count == 2


async def test_probe_failure_is_reported() -> None:
    environment = Environment.model_validate(
        {
            "name": "t",
            "base_urls": {},
            "connections": {"s3": {"kind": "http", "url": "http://minio.test"}},
        }
    )
    probe = ProbeExpect(
        name="receipt",
        connection="s3",
        http={"method": "HEAD", "path": "/r/7.pdf"},
        status=200,
        within="0.05s",
    )
    result = StepResult(name="s", ok=True, request=RedactedRequest(method="POST", url="/"))
    with respx.mock:
        respx.head("http://minio.test/r/7.pdf").mock(return_value=httpx.Response(404))
        await run_probes([probe], environment, SecretResolver(), {}, str, result, interval=0.01)
    assert result.ok is False
    assert result.effects[0].near_misses == ["status 404 ≠ 200"]


# -- multi-database Postgres -------------------------------------------------------------


def test_database_url_and_source_names() -> None:
    assert with_database("postgresql://u:p@h:5432/shop?sslmode=disable", "billing") == (
        "postgresql://u:p@h:5432/billing?sslmode=disable"
    )
    with pytest.raises(ValueError):
        with_database("postgresql://h/shop", "x; drop")
    assert source_name("pg_main", None) == "pg_main"
    assert source_name("pg_main", "billing") == "pg_main/billing"


def test_db_expectation_on_another_database() -> None:
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect.model_validate(
            {
                "db": [
                    {
                        "source": "pg_main",
                        "database": "billing",
                        "table": "invoices",
                        "op": "INSERT",
                    }
                ]
            }
        ),
    )
    shop = ChangeEvent(
        source="pg_main", kind="db", entity="invoices", op="INSERT", ts=datetime.now(UTC)
    )
    billing = shop.model_copy(update={"source": "pg_main/billing"})
    assert evaluate(step, [shop], "", {}, str, {})[0].met is False
    report = evaluate(step, [billing], "", {}, str, {})[0]
    assert report.met and report.expectation == "pg_main/billing invoices INSERT"


def test_journey_arms_the_right_database() -> None:
    service_map = ServiceMap.model_validate(
        {
            "schema_version": 2,
            "services": {
                "svc": {
                    "routes": {
                        "POST /x": {
                            "writes": [
                                {
                                    "source": "pg_main",
                                    "database": "billing",
                                    "table": "inv",
                                    "key": {"id": "$.response.id"},
                                }
                            ]
                        }
                    }
                }
            },
        }
    )
    expect = watch_list(plan(service_map, "svc", "POST /x"))
    assert [(d.source, d.database, d.table) for d in expect.db] == [("pg_main", "billing", "inv")]
