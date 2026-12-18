"""Run a `journey: auto` step: arm every watcher the plan needs before the call, then follow
hops after it. Results go to StepResult.journey and, as `journey …` effects, into the
existing reports, evidence and failure grouping."""

import asyncio
import os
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
    NatsExpect,
    RabbitExpect,
    ServiceMap,
    Step,
)
from qa_mcp.journey.evaluate import JourneyEvaluator
from qa_mcp.journey.planner import Plan, plan
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.side_effects import Armed, _events, arm_side_effects
from qa_mcp.secrets.resolver import SecretResolver

# Upper bound for `journey_cap` (QA_MCP_JOURNEY_MAX_CAP, seconds). Default one hour.
HARD_CAP_S = float(os.environ.get("QA_MCP_JOURNEY_MAX_CAP", "3600"))
DEFAULT_MAP = "examples/service-map.yaml"


@dataclass
class Prepared:
    plan: Plan
    armed: Armed
    environment: Environment


def load_map(name: str | None) -> ServiceMap:
    """The named map; else service-map.yaml in the first config root that has one; else the
    example map."""
    from qa_mcp.paths import config_roots, resolve_allowed

    if not name:
        for base in config_roots():
            for candidate in (base / "service-map.yaml", base / "maps" / "service-map.yaml"):
                if candidate.is_file():
                    loaded = yaml.safe_load(candidate.read_text(encoding="utf-8"))
                    return ServiceMap.model_validate(loaded)
    path = resolve_allowed(
        name or DEFAULT_MAP,
        "examples/{name}.yaml",
        "maps/{name}.yaml",
        "service-maps/{name}.yaml",
    )
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return ServiceMap.model_validate(loaded)


def journey_dlq(hop_broker: str, topic: str, configured: list[str] | None) -> list[str]:
    if configured is not None:
        return list(configured)
    return [f"{topic}.dlq"] if hop_broker == "kafka" else []


def watch_list(journey: Plan) -> Expect:
    """Everything the plan touches, per broker, as an Expect used only for arming watchers."""
    db: dict[tuple[str, str, str], DbExpect] = {}
    kafka: dict[str, KafkaExpect] = {}
    nats: dict[tuple[str, str | None, str | None], NatsExpect] = {}
    rabbit: dict[tuple[str, str | None, str | None], RabbitExpect] = {}
    for hop in journey.hops:
        if hop.write is not None:
            key = (hop.write.source, hop.write.table, hop.write.op)
            db[key] = DbExpect(source=key[0], table=key[1], op=hop.write.op)
        if hop.topic is None:
            continue
        dlq = journey_dlq(hop.broker, hop.topic, hop.consume.dlq if hop.consume else None)
        if hop.broker == "kafka":
            for topic in [hop.topic, *dlq]:
                kafka[topic] = KafkaExpect(topic=topic, dlq=[])
        elif hop.broker == "nats":
            durable = hop.consume.group if hop.consume is not None else None
            nats[(hop.topic, hop.stream, durable)] = NatsExpect(
                subject=hop.topic, stream=hop.stream, consumed_by=durable, dlq=dlq
            )
        elif hop.broker == "rabbit":
            if hop.exchange:
                rabbit[("publish", hop.exchange, hop.topic)] = RabbitExpect(
                    op="publish", exchange=hop.exchange, routing_key=hop.topic, dlq=dlq
                )
            if hop.consume is not None:
                rabbit[("ack", hop.consume.group, None)] = RabbitExpect(
                    op="ack", queue=hop.consume.group
                )
    return Expect(
        db=list(db.values()),
        kafka=list(kafka.values()),
        nats=list(nats.values()),
        rabbit=list(rabbit.values()),
    )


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
    return Prepared(plan=journey, armed=armed, environment=environment)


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
        from qa_mcp.engine.suite import parse_duration

        cap_s = min(parse_duration(step.journey_cap), HARD_CAP_S)
        deadline = started + cap_s
        while True:
            from qa_mcp.correlation import apply as correlate

            events = correlate(await _events(prepared.armed), prepared.environment.correlation)
            offsets: dict[str, dict[tuple[str, int], int]] = {}
            if prepared.armed.kafka is not None:
                for group in evaluator.groups("kafka"):
                    offsets[group] = await prepared.armed.kafka.committed(group)
            now = time.monotonic()
            if evaluator.step(events, offsets, now) or now > deadline:
                break
            await asyncio.sleep(0.2)
        if not evaluator.done():
            evaluator.stop_at_cap(step.journey_cap)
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
        if hop.status in {"failed", "timeout", "still_running"}:
            result.failures.append(
                Failure(kind="effect", detail=f"journey {hop.label}: {hop.status} {hop.detail}")
            )
    for note in prepared.plan.notes:
        result.effects.append(EffectReport(expectation=f"journey note {note}", met=True))
    result.ok = not result.failures
