"""#11 journeys in the post-load sample, #17 regression attribution."""

from pathlib import Path

import yaml

from qa_mcp.config.models import Scenario, ServiceMap
from qa_mcp.perf.runner import journey_stats, with_journeys
from qa_mcp.perf.summary import apply_baselines
from qa_mcp.runner.models import RedactedRequest, ScenarioResult, StepResult

ROOT = Path(__file__).resolve().parents[2]
BASE = {"buy": {"p95_ms": 100.0, "error_rate": 0.0}, "get": {"p95_ms": 40.0, "error_rate": 0.0}}


def test_slow_step_is_primary_and_co_moving_step_is_a_knock_on() -> None:
    steps = [
        {"step": "buy", "p95_ms": 600.0, "error_rate": 0.0},
        {"step": "get", "p95_ms": 75.0, "error_rate": 0.0},
    ]
    by = {s["step"]: s for s in apply_baselines(steps, BASE, 0.15)}
    assert by["buy"]["flagged"] and by["buy"]["regression"] == "latency"
    assert by["get"]["flagged"] is False and by["get"]["knock_on_of"] == "buy"


def test_two_real_regressions_both_stay_flagged() -> None:
    steps = [
        {"step": "buy", "p95_ms": 600.0, "error_rate": 0.0},
        {"step": "get", "p95_ms": 400.0, "error_rate": 0.0},
    ]
    assert all(s["flagged"] for s in apply_baselines(steps, BASE, 0.15))


def test_error_regressions_are_never_explained_away() -> None:
    steps = [
        {"step": "buy", "p95_ms": 600.0, "error_rate": 0.0},
        {"step": "get", "p95_ms": 75.0, "error_rate": 0.2},
    ]
    by = {s["step"]: s for s in apply_baselines(steps, BASE, 0.15)}
    assert by["get"]["flagged"] and by["get"]["regression"] == "latency+errors"
    assert "knock_on_of" not in by["get"]


def test_post_load_sample_turns_on_journeys_for_mapped_routes() -> None:
    service_map = ServiceMap.model_validate(
        yaml.safe_load((ROOT / "examples/service-map.yaml").read_text())
    )
    scenario = Scenario.model_validate(
        yaml.safe_load((ROOT / "examples/scenarios/ticket_purchase.yaml").read_text())
    )
    sampled = with_journeys(scenario, service_map)
    modes = {step.name: step.journey for step in sampled.steps}
    assert modes == {"login": "off", "buy": "auto", "get": "off"}
    assert all(step.journey == "off" for step in scenario.steps)
    assert with_journeys(scenario, None) is scenario


def test_journey_stats_counts_and_p95() -> None:
    def result(status: str, ms: float) -> ScenarioResult:
        step = StepResult(
            name="buy",
            ok=status == "passed",
            request=RedactedRequest(method="POST", url="/"),
            journey=[{"label": "x consumes t", "status": status, "hop_latency_ms": ms}],
        )
        return ScenarioResult(scenario="s", ok=step.ok, steps=[step], duration_ms=1)

    stats = journey_stats([result("passed", 10), result("passed", 30), result("timeout", 900)])
    assert stats["x consumes t"]["passed"] == 2 and stats["x consumes t"]["failed"] == 1
    assert stats["x consumes t"]["statuses"] == {"timeout": 1}
    assert stats["x consumes t"]["p95_hop_ms"] == 900
