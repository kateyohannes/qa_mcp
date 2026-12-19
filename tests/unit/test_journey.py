"""Phase 9 journeys: planner, expressions, hop evaluator, validator, reports. No services."""

from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from qa_mcp.config.models import Scenario, ServiceMap, Step
from qa_mcp.config.validate import validate_scenario_text, validate_service_map_text
from qa_mcp.journey.evaluate import JourneyEvaluator
from qa_mcp.journey.expr import MISSING, parse_scope, resolve, same, valid
from qa_mcp.journey.planner import match_route, plan
from qa_mcp.reports.render import _hop_cases
from qa_mcp.watchers.base import ChangeEvent

ROOT = Path(__file__).resolve().parents[2]
TRACE = "a" * 32


def _example_map() -> ServiceMap:
    loaded = yaml.safe_load((ROOT / "examples/service-map.yaml").read_text(encoding="utf-8"))
    return ServiceMap.model_validate(loaded)


def _map(services: dict[str, object]) -> ServiceMap:
    return ServiceMap.model_validate({"schema_version": 2, "services": services})


def _db(source: str, table: str, after: dict[str, object], trace: str | None = None) -> ChangeEvent:
    return ChangeEvent(
        source=source,
        kind="db",
        entity=table,
        op="INSERT",
        after=after,
        ts=datetime.now(UTC),
        trace_id=trace,
    )


def _msg(
    topic: str, after: dict[str, object], offset: int, trace: str | None = None
) -> ChangeEvent:
    return ChangeEvent(
        source="kafka_main",
        kind="kafka",
        entity=topic,
        op="publish",
        after=after,
        ts=datetime.now(UTC),
        trace_id=trace,
        raw={"partition": 0, "offset": offset},
    )


def _healthy_events(notif_event_id: int = 42) -> list[ChangeEvent]:
    return [
        _db("pg_main", "orders", {"id": 7, "event_id": 42, "qty": 1, "status": "created"}, TRACE),
        _msg("order.created", {"id": 7, "event_id": 42, "qty": 1}, 3, TRACE),
        _db("pg_main", "payments", {"order_id": 7, "status": "paid"}),
        _msg("payment.completed", {"order_id": 7, "status": "paid"}, 11),
        _db(
            "pg_main",
            "notifications",
            {"order_id": 7, "event_id": notif_event_id, "channel": "in_app"},
            TRACE,
        ),
        _msg("notification.sent", {"order_id": 7, "channel": "in_app"}, 5, TRACE),
    ]


ALL_CONSUMED = {
    "payment-svc": {("order.created", 0): 4},
    "notification-svc": {("order.created", 0): 4},
}


def _evaluator(service_map: ServiceMap | None = None, response: object = None) -> JourneyEvaluator:
    planned = plan(service_map or _example_map(), "order-svc", "POST /orders")
    return JourneyEvaluator(
        planned,
        trace_id=TRACE,
        request={"event_id": "42", "qty": "1"},
        response={"id": 7, "status": "created"} if response is None else response,
        context={},
        secret=lambda alias: alias,
        started=0.0,
    )


def _status(evaluator: JourneyEvaluator) -> dict[str, str]:
    return {hop.label: hop.status for hop in evaluator.summary()}


# -- planner ------------------------------------------------------------------------------


def test_golden_plan_for_example_map() -> None:
    planned = plan(_example_map(), "order-svc", "POST /orders")
    assert [(hop.id, hop.parent, hop.label) for hop in planned.hops] == [
        ("h1", None, "order-svc writes pg_main.orders INSERT"),
        ("h2", None, "order-svc publishes order.created"),
        ("h3", "h2", "payment-svc consumes order.created"),
        ("h4", "h3", "payment-svc writes pg_main.payments INSERT"),
        ("h5", "h3", "payment-svc publishes payment.completed"),
        ("h6", "h2", "notification-svc consumes order.created"),
        ("h7", "h6", "notification-svc writes pg_main.notifications INSERT"),
        ("h8", "h6", "notification-svc publishes notification.sent"),
    ]


def test_route_matching_with_path_params() -> None:
    routes = ["GET /orders/{id}", "POST /orders"]
    assert match_route(routes, "GET /orders/{{order_id}}") == "GET /orders/{id}"
    assert match_route(routes, "GET /orders/17") == "GET /orders/{id}"
    assert match_route(routes, "post /orders") == "POST /orders"
    assert match_route(routes, "DELETE /orders/1") is None


def test_unknown_route_is_a_clear_error() -> None:
    with pytest.raises(ValueError, match="no route for"):
        plan(_example_map(), "order-svc", "PATCH /orders/1")


def test_cycles_stop_and_depth_is_limited() -> None:
    services = {
        "a": {
            "routes": {"POST /x": {"publishes": [{"topic": "t1", "key": {"id": "$.response.id"}}]}},
            "on_consume": {"t2": {"group": "a", "publishes": [{"topic": "t1"}]}},
        },
        "b": {"on_consume": {"t1": {"group": "b", "publishes": [{"topic": "t2"}]}}},
    }
    planned = plan(_map(services), "a", "POST /x", depth=10)
    assert any(note.startswith("cycle_stopped") for note in planned.notes)
    assert len(planned.hops) < 20
    shallow = plan(_map(services), "a", "POST /x", depth=1)
    assert [hop.kind for hop in shallow.hops] == ["publish"]
    assert any(note.startswith("depth_limit") for note in shallow.notes)


# -- expressions --------------------------------------------------------------------------


def test_expressions() -> None:
    scopes: dict[str, object] = {"response": {"id": 7}, "event": {"order": {"id": 9}}}
    assert parse_scope("$.event.order.id") == ("event", "$.order.id")
    assert resolve("$.response.id", scopes, {}, str) == 7
    assert resolve("$.event.order.id", scopes, {}, str) == 9
    assert resolve("$.request.x", scopes, {}, str) is MISSING
    assert resolve("{{ n }}", scopes, {"n": 3}, str) == "3"
    assert resolve("in_app", scopes, {}, str) == "in_app"
    assert same(42, "42") and not same(42, "43") and not same(True, 1)
    assert valid("$.event.id") is None
    assert valid("$.nowhere.id") is not None


# -- evaluator ----------------------------------------------------------------------------


def test_healthy_journey_passes_every_hop() -> None:
    evaluator = _evaluator()
    assert evaluator.step(_healthy_events(), ALL_CONSUMED, now=0.5) is True
    assert set(_status(evaluator).values()) == {"passed"}
    first = evaluator.summary()[0]
    assert first.latency_ms is not None and first.hop_latency_ms is not None


def test_wrong_data_fails_exactly_the_write_check() -> None:
    evaluator = _evaluator()
    evaluator.step(_healthy_events(notif_event_id=43), ALL_CONSUMED, now=0.5)
    results = {hop.label: hop for hop in evaluator.summary()}
    bad = results["notification-svc writes pg_main.notifications INSERT"]
    assert bad.status == "failed"
    assert "event_id: 43 ≠ 42" in bad.detail
    others = [hop for label, hop in results.items() if label != bad.label]
    assert all(hop.status == "passed" for hop in others)


def test_unconsumed_branch_times_out_and_skips_children_only() -> None:
    evaluator = _evaluator()
    offsets = {"payment-svc": {("order.created", 0): 4}}
    events = [
        e for e in _healthy_events() if e.entity not in {"notifications", "notification.sent"}
    ]
    assert evaluator.step(events, offsets, now=1.0) is False
    evaluator.step(events, offsets, now=16.5)
    status = _status(evaluator)
    assert status["notification-svc consumes order.created"] == "timeout"
    assert status["notification-svc writes pg_main.notifications INSERT"] == "skipped"
    assert status["notification-svc publishes notification.sent"] == "skipped"
    assert status["payment-svc writes pg_main.payments INSERT"] == "passed"
    detail = next(h.detail for h in evaluator.summary() if h.id == "h6")
    assert "no committed offset" in detail


def test_strict_correlation_rejects_other_orders_and_foreign_traces() -> None:
    evaluator = _evaluator()
    events = _healthy_events()
    events[4] = _db(
        "pg_main", "notifications", {"order_id": 8, "event_id": 42, "channel": "in_app"}
    )
    events.append(
        _db(
            "pg_main",
            "notifications",
            {"order_id": 7, "event_id": 42, "channel": "in_app"},
            "b" * 32,
        )
    )
    evaluator.step(events, ALL_CONSUMED, now=0.5)
    evaluator.step(events, ALL_CONSUMED, now=30.0)
    hop = next(h for h in evaluator.summary() if h.id == "h7")
    assert hop.status == "timeout"
    assert "none with order_id=7" in hop.detail


def test_two_rows_for_one_key_is_ambiguous() -> None:
    evaluator = _evaluator()
    events = _healthy_events() + [_db("pg_main", "payments", {"order_id": 7, "status": "paid"})]
    evaluator.step(events, ALL_CONSUMED, now=0.5)
    assert "ambiguous" in next(h.detail for h in evaluator.summary() if h.id == "h4")


def test_missing_response_field_fails_the_key() -> None:
    evaluator = _evaluator(response={"order_id": 7})
    evaluator.step(_healthy_events(), ALL_CONSUMED, now=0.5)
    first = evaluator.summary()[0]
    assert first.status == "failed" and "$.response.id found nothing" in first.detail


def test_optional_and_when_branches_are_not_applicable() -> None:
    services = {
        "a": {
            "routes": {"POST /x": {"publishes": [{"topic": "t", "key": {"id": "$.response.id"}}]}}
        },
        "b": {
            "on_consume": {
                "t": {
                    "group": "b",
                    "optional": True,
                    "within": "1s",
                    "writes": [{"source": "s", "table": "r", "key": {"id": "$.event.id"}}],
                }
            }
        },
        "c": {
            "on_consume": {
                "t": {
                    "group": "c",
                    "when": {"kind": "vip"},
                    "writes": [{"source": "s", "table": "q", "key": {"id": "$.event.id"}}],
                }
            }
        },
    }
    planned = plan(_map(services), "a", "POST /x")
    evaluator = JourneyEvaluator(
        planned, trace_id=TRACE, request={}, response={"id": 1}, context={}, secret=str, started=0.0
    )
    events = [_msg("t", {"id": 1, "kind": "basic"}, 0, TRACE)]
    evaluator.step(events, {}, now=0.2)
    evaluator.step(events, {}, now=5.0)
    status = {hop.label: hop.status for hop in evaluator.summary()}
    assert status["b consumes t"] == "not_applicable"
    assert status["b writes s.r INSERT"] == "not_applicable"
    assert status["c consumes t"] == "not_applicable"
    assert evaluator.done()


def test_skip_all_marks_pending_hops() -> None:
    evaluator = _evaluator()
    evaluator.skip_all("request failed: status 500 not in [201]")
    assert set(_status(evaluator).values()) == {"skipped"}


# -- validator, compatibility, reports ----------------------------------------------------


def test_example_map_v2_is_valid() -> None:
    result = validate_service_map_text((ROOT / "examples/service-map.yaml").read_text())
    assert result["ok"] is True, result


def test_orphan_consumer_and_bad_expression_are_errors() -> None:
    text = yaml.safe_dump(
        {
            "schema_version": 2,
            "services": {
                "a": {
                    "routes": {
                        "POST /x": {
                            "writes": [{"source": "s", "table": "t", "key": {"id": "$.nope.id"}}]
                        }
                    }
                },
                "b": {"on_consume": {"never.published": {"group": "b"}}},
            },
        }
    )
    result = validate_service_map_text(text)
    assert result["ok"] is False
    messages = " ".join(err["msg"] for err in result["errors"])
    assert "never.published" in messages and "$.nope.id" in messages


def test_v1_maps_and_existing_scenarios_still_validate() -> None:
    v1 = {"services": {"svc": {"publishes": ["a.t"], "consumes": ["a.t"]}}, "flows": ["a.t → svc"]}
    assert validate_service_map_text(yaml.safe_dump(v1))["ok"] is True
    for path in sorted((ROOT / "examples/scenarios").glob("*.yaml")):
        assert validate_scenario_text(path.read_text())["ok"] is True, path
        scenario = Scenario.model_validate(yaml.safe_load(path.read_text()))
        raw = yaml.safe_load(path.read_text())
        for step, definition in zip(scenario.steps, raw["steps"], strict=True):
            assert step.journey == definition.get("journey", "off")
    assert Step(name="s", call="GET /").journey == "off"


def test_junit_has_one_case_per_hop() -> None:
    step = {
        "name": "place_order",
        "journey": [
            {"label": "x writes t INSERT", "status": "passed", "hop_latency_ms": 12.0},
            {"label": "y consumes e", "status": "timeout", "detail": "nothing within 15s"},
            {"label": "y writes u INSERT", "status": "skipped", "detail": "y consumes e timeout"},
        ],
    }
    cases = _hop_cases("order_journey", step)
    assert [c.name for c in cases] == [
        "place_order › x writes t INSERT",
        "place_order › y consumes e",
        "place_order › y writes u INSERT",
    ]
    assert cases[1].is_failure() and cases[2].is_skipped() and not cases[0].is_failure()


def test_plan_journey_tool() -> None:
    from qa_mcp.server import plan_journey

    result = plan_journey("order-svc", "POST /orders")
    assert result["route"] == "POST /orders"
    assert len(result["hops"]) == 8


# -- runner glue: scenario → prepare → HTTP → finish (watchers and HTTP faked) ------------


class _FakeWatcher:
    def __init__(self, events: list[ChangeEvent]) -> None:
        self.events = events

    async def collect(self, cursor: object, until: object) -> list[ChangeEvent]:
        return self.events


class _FakeKafka:
    async def committed(self, group: str) -> dict[tuple[str, int], int]:
        return ALL_CONSUMED.get(group, {})


def _scenario_env() -> tuple[Scenario, object]:
    from qa_mcp.config.models import Environment

    environment = Environment.model_validate(
        {"name": "t", "base_urls": {"order-svc": "http://order-svc"}, "connections": {}}
    )
    scenario = Scenario.model_validate(
        {
            "scenario": "order_journey",
            "steps": [
                {
                    "name": "place_order",
                    "call": "POST /orders",
                    "service": "order-svc",
                    "body": {"event_id": "42", "qty": "1"},
                    "journey": "auto",
                    "expect": {"status": 201},
                }
            ],
        }
    )
    return scenario, environment


@pytest.mark.parametrize(("status", "ok"), [(201, True), (500, False)])
async def test_runner_follows_the_journey(
    monkeypatch: pytest.MonkeyPatch, status: int, ok: bool
) -> None:
    import httpx
    import respx

    import qa_mcp.journey.run as journey_run
    from qa_mcp.runner.scenario import execute_scenario
    from qa_mcp.runner.side_effects import Armed
    from qa_mcp.secrets.resolver import SecretResolver
    from qa_mcp.watchers.base import Cursor

    async def fake_arm(*args: object, **kwargs: object) -> Armed:
        # The runner makes a fresh trace id per request, so these events are untraced and
        # must correlate through the map's key fields alone.
        events = [e.model_copy(update={"trace_id": None}) for e in _healthy_events()]
        watcher = _FakeWatcher(events)
        return Armed(
            cursors=[(watcher, Cursor(watcher="fake"))], since=0.0, kafka=_FakeKafka(), logs=[]
        )

    monkeypatch.setattr(journey_run, "arm_side_effects", fake_arm)
    scenario, environment = _scenario_env()
    with respx.mock:
        respx.post("http://order-svc/orders").mock(
            return_value=httpx.Response(status, json={"id": 7, "status": "created"})
        )
        result = await execute_scenario(scenario, environment, SecretResolver())  # type: ignore[arg-type]
    step = result.steps[0]
    statuses = {str(hop["status"]) for hop in step.journey}
    assert result.ok is ok
    assert len(step.journey) == 8
    if ok:
        assert statuses == {"passed"}
        assert any(e.expectation.startswith("journey ") for e in step.effects)
    else:
        assert statuses == {"skipped"}
        assert "request failed" in str(step.journey[0]["detail"])


# -- #13 cap and $.row --------------------------------------------------------------------


def test_cap_marks_waiting_hops_still_running_not_skipped() -> None:
    evaluator = _evaluator()
    events = [e for e in _healthy_events() if e.entity != "payments"]
    evaluator.step(events, ALL_CONSUMED, now=1.0)
    evaluator.stop_at_cap("5s")
    status = _status(evaluator)
    assert status["payment-svc writes pg_main.payments INSERT"] == "still_running"
    assert status["payment-svc publishes payment.completed"] == "passed"
    assert "journey cap (5s)" in next(h.detail for h in evaluator.summary() if h.id == "h4")


def test_row_scope_checks_the_event_against_the_written_row() -> None:
    services = {
        "a": {
            "routes": {
                "POST /x": {
                    "writes": [{"source": "s", "table": "orders", "key": {"id": "$.response.id"}}],
                    "publishes": [
                        {"topic": "t", "key": {"id": "$.row.id"}, "check": {"total": "$.row.total"}}
                    ],
                }
            }
        },
    }
    planned = plan(_map(services), "a", "POST /x")
    row = _db("s", "orders", {"id": 3, "total": 90}, TRACE)

    def run(total: int) -> list[str]:
        evaluator = JourneyEvaluator(
            planned,
            trace_id=TRACE,
            request={},
            response={"id": 3},
            context={},
            secret=str,
            started=0.0,
        )
        evaluator.step([row, _msg("t", {"id": 3, "total": total}, 0, TRACE)], {}, now=0.5)
        return [h.status for h in evaluator.summary()]

    assert run(90) == ["passed", "passed"]
    assert run(91) == ["passed", "failed"]
