"""Round 3 of the external gap list: default dead letters on NATS and RabbitMQ, automatic
journey cap, depth 50."""

from datetime import UTC, datetime

import pytest

from qa_mcp.config.models import Expect, ServiceMap, Step
from qa_mcp.journey.evaluate import JourneyEvaluator
from qa_mcp.journey.planner import plan
from qa_mcp.journey.run import _discover_rabbit_dead_letters, cap_seconds, watch_list
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.nats import NatsWatcher, mark_consumed

TRACE = "e" * 32


def _map(broker: str, **consume: object) -> ServiceMap:
    publish: dict[str, object] = {
        "broker": broker,
        "topic": "orders.created",
        "key": {"id": "$.response.id"},
    }
    if broker == "nats":
        publish["stream"] = "ORDERS"
    if broker == "rabbit":
        publish["exchange"] = "shop"
    return ServiceMap.model_validate(
        {
            "schema_version": 2,
            "services": {
                "orders": {"routes": {"POST /orders": {"publishes": [publish]}}},
                "mailer": {"on_consume": {"orders.created": {"group": "mailer", **consume}}},
            },
        }
    )


def test_nats_journey_fails_on_jetstream_dead_letter_advisory_without_config() -> None:
    planned = plan(_map("nats"), "orders", "POST /orders")
    evaluator = JourneyEvaluator(
        planned, trace_id=TRACE, request={}, response={"id": 5}, context={}, secret=str, started=0.0
    )
    watcher = NatsWatcher("nats", "")
    msg = watcher.ring.append(
        ChangeEvent(
            source="nats",
            kind="nats",
            entity="orders.created",
            op="publish",
            after={"id": 5},
            ts=datetime.now(UTC),
            raw={"stream": "ORDERS", "seq": 9},
        )
    )
    other = watcher.accept_advisory("ORDERS", "mailer", "max_deliveries", b'{"stream_seq": 8}')
    evaluator.step([msg, other], {}, now=0.5)
    assert evaluator.summary()[1].status == "pending"
    dead = watcher.accept_advisory("ORDERS", "mailer", "max_deliveries", b'{"stream_seq": 9}')
    evaluator.step([msg, other, dead], {}, now=0.6)
    hop = evaluator.summary()[1]
    assert hop.status == "failed" and "max_deliveries" in hop.detail


def test_nats_expectation_consumed_by_fails_on_advisory() -> None:
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect.model_validate(
            {"nats": [{"subject": "orders.created", "stream": "ORDERS", "consumed_by": "mailer"}]}
        ),
    )
    watcher = NatsWatcher("nats", "")
    msg = ChangeEvent(
        source="nats",
        kind="nats",
        entity="orders.created",
        op="publish",
        after={"id": 5},
        ts=datetime.now(UTC),
        raw={"stream": "ORDERS", "seq": 9},
    )
    mark_consumed(msg, ack_floor=9, seq=9, durable="mailer")
    assert evaluate(step, [msg], "", {}, str, {})[0].met is True
    dead = watcher.accept_advisory("ORDERS", "mailer", "terminated", b'{"stream_seq": 9}')
    assert evaluate(step, [msg, dead], "", {}, str, {})[0].met is False


class _Rabbit:
    def __init__(self, target: tuple[str, str | None] | None) -> None:
        self.target = target

    def dead_letter_target(self, queue: str) -> tuple[str, str | None] | None:
        assert queue == "mailer"
        return self.target


class _Hub:
    def __init__(self, rabbit: _Rabbit) -> None:
        self.rabbit = rabbit

    async def open_rabbit(self, environment: object, resolver: object) -> _Rabbit:
        return self.rabbit


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        (("dlx", None), ["dlx/orders.created"]),
        (("dlx", "dead.mail"), ["dlx/dead.mail"]),
        (None, None),
    ],
)
async def test_rabbit_dead_letter_exchange_is_discovered(
    monkeypatch: pytest.MonkeyPatch,
    target: tuple[str, str | None] | None,
    expected: list[str] | None,
) -> None:
    import qa_mcp.watchers.hub as hub_module

    monkeypatch.setattr(hub_module, "get_hub", lambda: _Hub(_Rabbit(target)))
    planned = plan(_map("rabbit"), "orders", "POST /orders")
    await _discover_rabbit_dead_letters(planned, object(), object())  # type: ignore[arg-type]
    consume = next(h for h in planned.hops if h.kind == "consume")
    assert consume.consume is not None and consume.consume.dlq == expected
    if expected:
        rabbit = watch_list(planned).rabbit
        assert any(item.op == "publish" and expected[0] in item.dlq for item in rabbit)


async def test_configured_rabbit_dlq_is_not_overridden(monkeypatch: pytest.MonkeyPatch) -> None:
    import qa_mcp.watchers.hub as hub_module

    monkeypatch.setattr(hub_module, "get_hub", lambda: _Hub(_Rabbit(("dlx", None))))
    planned = plan(_map("rabbit", dlq=["mine/x"]), "orders", "POST /orders")
    await _discover_rabbit_dead_letters(planned, object(), object())  # type: ignore[arg-type]
    assert next(h for h in planned.hops if h.kind == "consume").consume.dlq == ["mine/x"]  # type: ignore[union-attr]


def test_auto_cap_follows_the_slowest_chain() -> None:
    service_map = ServiceMap.model_validate(
        {
            "schema_version": 2,
            "services": {
                "a": {"routes": {"POST /x": {"publishes": [{"topic": "t", "within": "20s"}]}}},
                "b": {
                    "on_consume": {
                        "t": {
                            "group": "b",
                            "within": "200s",
                            "writes": [{"source": "s", "table": "r", "within": "100s"}],
                        }
                    }
                },
            },
        }
    )
    planned = plan(service_map, "a", "POST /x")
    step = Step(name="s", call="POST /x", service="a", journey="auto")
    assert cap_seconds(planned, step) == 20 + 200 + 100 + 30
    fixed = step.model_copy(update={"journey_cap": "45s"})
    assert cap_seconds(planned, fixed) == 45
    small = plan(
        ServiceMap.model_validate(
            {
                "schema_version": 2,
                "services": {
                    "a": {
                        "routes": {
                            "POST /x": {"writes": [{"source": "s", "table": "r", "within": "1s"}]}
                        }
                    }
                },
            }
        ),
        "a",
        "POST /x",
    )
    assert cap_seconds(small, step) == 60
    over = step.model_copy(update={"journey_overrides": {"b consumes t": "500s"}})
    assert cap_seconds(planned, over) == 20 + 500 + 100 + 30


def test_depth_can_go_to_50() -> None:
    assert Step(name="s", call="POST /x", journey_depth=50).journey_depth == 50
    with pytest.raises(ValueError):
        Step(name="s", call="POST /x", journey_depth=51)


# -- #3: no prior config needed; codes from test sinks -----------------------------------

SHOP = """
openapi: 3.0.3
info: {title: shop, version: "1"}
security: [{bearer: []}]
components:
  securitySchemes:
    bearer: {type: http, scheme: bearer}
paths:
  /orders:
    get:
      responses: {"200": {description: ok}}
  /health:
    get:
      security: []
      responses: {"200": {description: ok}}
"""


def test_ensure_loaded_tries_the_usual_spec_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    import qa_mcp.spec.openapi as openapi

    tried: list[str] = []

    def fake_load(service: str, source: str) -> dict[str, object]:
        tried.append(source)
        if not source.endswith("/v3/api-docs"):
            raise ValueError("404")
        openapi.SPECS[service] = openapi.LoadedSpec(
            service=service,
            source=source,
            version="3.0.3",
            endpoints=[openapi.Endpoint(method="GET", path="/x", path_regex="/x")],
        )
        return {}

    monkeypatch.setattr(openapi, "load_openapi", fake_load)
    openapi.SPECS.pop("spring", None)
    loaded = openapi.ensure_loaded("spring", "http://spring.test/")
    assert loaded.source == "http://spring.test/v3/api-docs"
    assert tried == ["http://spring.test/openapi.json", "http://spring.test/v3/api-docs"]
    assert openapi.ensure_loaded("spring", "http://spring.test") is loaded  # cached
    openapi.SPECS.pop("spring", None)
    monkeypatch.setattr(
        openapi, "load_openapi", lambda s, src: (_ for _ in ()).throw(ValueError("x"))
    )
    with pytest.raises(ValueError, match="no OpenAPI found"):
        openapi.ensure_loaded("spring", "http://spring.test")


async def test_security_checks_run_without_a_security_section(tmp_path: object) -> None:
    from pathlib import Path

    import httpx
    import respx

    from qa_mcp.ext.security import run_security_checks
    from qa_mcp.spec.openapi import SPECS, load_openapi

    root = Path(str(tmp_path))
    (root / "shop.yaml").write_text(SHOP)
    env = root / "lab.yaml"
    env.write_text("name: lab\nbase_urls: {shop: 'http://shop.test'}\nconnections: {}\n")
    load_openapi("shop", str(root / "shop.yaml"))
    try:
        with respx.mock:
            respx.get("http://shop.test/orders").mock(return_value=httpx.Response(200, json=[]))
            respx.get("http://shop.test/health").mock(return_value=httpx.Response(200))
            result = await run_security_checks("shop", str(env))
    finally:
        SPECS.pop("shop", None)
    assert result["mode"].startswith("derived from OpenAPI")
    assert any("idor" in item for item in result["skipped"])
    assert result["ok"] is False
    assert any("/orders" in f["detail"] for f in result["failures"])
    assert not any("/health" in f["detail"] for f in result["failures"])


async def test_capture_code_reads_only_a_new_code_from_the_test_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx
    import respx

    from qa_mcp.config.models import Environment, Scenario
    from qa_mcp.runner.scenario import execute_scenario
    from qa_mcp.secrets.resolver import SecretResolver

    environment = Environment.model_validate(
        {
            "name": "lab",
            "base_urls": {"auth": "http://auth.test"},
            "connections": {"mailpit": {"kind": "http", "url": "http://mailpit.test"}},
        }
    )
    scenario = Scenario.model_validate(
        {
            "scenario": "otp",
            "steps": [
                {
                    "name": "start",
                    "call": "POST /login",
                    "service": "auth",
                    "expect": {"status": 202},
                    "capture_code": {
                        "connection": "mailpit",
                        "path": "/api/v1/search?query=to:{{ email }}",
                        "regex": "code (\\d{6})",
                        "var": "otp",
                        "within": "2s",
                    },
                },
                {
                    "name": "verify",
                    "call": "POST /verify",
                    "service": "auth",
                    "body": {"otp": "{{ otp }}"},
                    "expect": {"status": 200},
                },
            ],
            "vars": {"email": "qa@test"},
        }
    )
    sink = [
        httpx.Response(200, text='[{"Snippet": "your code 111111"}]'),
        httpx.Response(200, text='[{"Snippet": "your code 111111"}]'),
        httpx.Response(
            200, text='[{"Snippet": "your code 111111"}, {"Snippet": "your code 222222"}]'
        ),
    ]
    with respx.mock:
        respx.get(url__startswith="http://mailpit.test/api/v1/search").mock(side_effect=sink)
        respx.post("http://auth.test/login").mock(return_value=httpx.Response(202))
        verify = respx.post("http://auth.test/verify").mock(return_value=httpx.Response(200))
        monkeypatch.setattr("qa_mcp.runner.codes.asyncio.sleep", _no_sleep)
        result = await execute_scenario(scenario, environment, SecretResolver())
    assert result.ok, [(s.name, s.failures) for s in result.steps]
    assert verify.calls[0].request.content == b'{"otp":"222222"}'


async def _no_sleep(_seconds: float) -> None:
    return None


async def test_capture_code_is_refused_on_production() -> None:
    from qa_mcp.config.models import CaptureCode, Environment
    from qa_mcp.runner import codes
    from qa_mcp.secrets.resolver import SecretResolver

    environment = Environment.model_validate(
        {
            "name": "prod",
            "is_production": True,
            "base_urls": {},
            "connections": {"mailpit": {"kind": "http", "url": "http://mailpit.test"}},
        }
    )
    with pytest.raises(PermissionError, match="production"):
        await codes.before(
            CaptureCode(connection="mailpit", path="/x"), environment, SecretResolver(), {}, str
        )


@pytest.mark.parametrize(
    ("info", "expected"),
    [
        ({"arguments": {"x-dead-letter-exchange": "dlx"}}, ("dlx", None)),
        (
            {"arguments": {"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "dead"}},
            ("dlx", "dead"),
        ),
        (
            {"arguments": {}, "effective_policy_definition": {"dead-letter-exchange": "pdlx"}},
            ("pdlx", None),
        ),
        ({"arguments": {"x-dead-letter-exchange": ""}}, None),
        ({}, None),
    ],
)
def test_rabbit_dead_letter_target_from_arguments_or_policy(
    monkeypatch: pytest.MonkeyPatch, info: dict[str, object], expected: object
) -> None:
    from qa_mcp.watchers.rabbit import RabbitWatcher

    watcher = RabbitWatcher("rabbit", "amqp://u:p@h:5672/")
    monkeypatch.setattr(watcher, "_queue_info", lambda queue: info)
    assert watcher.dead_letter_target("mailer") == expected
