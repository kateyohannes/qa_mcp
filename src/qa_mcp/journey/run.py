"""Run a `journey: auto` step: arm every watcher the plan needs before the call, then follow
hops after it. Results go to StepResult.journey and, as `journey …` effects, into the
existing reports, evidence and failure grouping."""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import yaml

from qa_mcp.config.models import (
    DbExpect,
    Environment,
    Expect,
    KafkaExpect,
    ServiceMap,
    Step,
)
from qa_mcp.journey.evaluate import JourneyEvaluator
from qa_mcp.journey.planner import Plan, plan
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.side_effects import Armed, _events, arm_side_effects
from qa_mcp.secrets.resolver import SecretResolver

HARD_CAP_S = 300.0
DEFAULT_MAP = "examples/service-map.yaml"


@dataclass
class Prepared:
    plan: Plan
    armed: Armed


def load_map(name: str | None) -> ServiceMap:
    from qa_mcp.paths import resolve_allowed

    path = resolve_allowed(
        name or DEFAULT_MAP,
        "examples/{name}.yaml",
        "maps/{name}.yaml",
        "service-maps/{name}.yaml",
    )
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return ServiceMap.model_validate(loaded)


def watch_list(journey: Plan) -> Expect:
    """The db sources/tables and topics the plan touches, as an Expect used only for arming."""
    db: dict[tuple[str, str, str], DbExpect] = {}
    topics: dict[str, KafkaExpect] = {}
    for hop in journey.hops:
        if hop.write is not None:
            key = (hop.write.source, hop.write.table, hop.write.op)
            db[key] = DbExpect(source=key[0], table=key[1], op=hop.write.op)
        if hop.topic is not None:
            topics[hop.topic] = KafkaExpect(topic=hop.topic, dlq=[])
    return Expect(db=list(db.values()), kafka=list(topics.values()))


async def prepare(
    step: Step,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> Prepared:
    if not step.service:
        raise ValueError(f"step {step.name!r}: journey: auto needs `service`")
    service_map = load_map(step.journey_map or environment.service_map)
    journey = plan(service_map, step.service, step.call, step.journey_depth)
    arming = Step(name=f"{step.name}:journey", call=step.call, expect=watch_list(journey))
    armed = await arm_side_effects(arming, environment, resolver, context, secret)
    return Prepared(plan=journey, armed=armed)


async def finish(
    prepared: Prepared,
    step: Step,
    result: StepResult,
    capture: dict[str, object],
    context: dict[str, Any],
    secret: Callable[[str], str],
    started: float,
) -> None:
    evaluator = JourneyEvaluator(
        prepared.plan,
        trace_id=result.trace_id,
        request=capture.get("request"),
        response=capture.get("response"),
        context=context,
        secret=secret,
        started=started,
        overrides=step.journey_overrides,
    )
    request_failed = [f for f in result.failures if f.kind in {"status", "error"}]
    if request_failed:
        evaluator.skip_all("request failed: " + request_failed[0].detail)
    else:
        deadline = started + HARD_CAP_S
        while True:
            events = await _events(prepared.armed)
            offsets: dict[str, dict[tuple[str, int], int]] = {}
            if prepared.armed.kafka is not None:
                for group in evaluator.groups():
                    offsets[group] = await prepared.armed.kafka.committed(group)
            now = time.monotonic()
            if evaluator.step(events, offsets, now) or now > deadline:
                break
            await asyncio.sleep(0.2)
        evaluator.skip_all(f"journey hard cap {HARD_CAP_S:.0f}s reached")
    hops = evaluator.summary()
    result.journey = [hop.model_dump() for hop in hops]
    for hop in hops:
        result.effects.append(
            EffectReport(
                expectation=f"journey {hop.label}",
                met=hop.status in {"passed", "not_applicable"},
                matched=hop.matched,
                near_misses=[f"{hop.status}: {hop.detail}"] if hop.detail else [],
            )
        )
        if hop.status in {"failed", "timeout"}:
            result.failures.append(
                Failure(kind="effect", detail=f"journey {hop.label}: {hop.status} {hop.detail}")
            )
    for note in prepared.plan.notes:
        result.effects.append(EffectReport(expectation=f"journey note {note}", met=True))
    result.ok = not result.failures
