"""Run a `journey: auto` step: arm every watcher the plan needs before the call, then follow
hops after it. Results go to StepResult.journey and, as `journey …` effects, into the
existing reports, evidence and failure grouping."""

import asyncio
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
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
from qa_mcp.runner import infra
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.side_effects import Armed, _events, arm_side_effects, committed_offsets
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
    db: dict[tuple[str, str, str, str], DbExpect] = {}
    kafka: dict[str, KafkaExpect] = {}
    nats: dict[tuple[str, str | None, str | None], NatsExpect] = {}
    rabbit: dict[tuple[str, str | None, str | None], RabbitExpect] = {}
    for hop in journey.hops:
        if hop.write is not None:
            key = (hop.write.source, hop.write.database or "", hop.write.table, hop.write.op)
            db[key] = DbExpect(
                source=hop.write.source,
                database=hop.write.database,
                table=hop.write.table,
                op=hop.write.op,
            )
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


async def _discover_rabbit_dead_letters(
    journey: Plan, environment: Environment, resolver: SecretResolver
) -> None:
    """RabbitMQ consume hops without `dlq`: use the queue's own dead-letter exchange."""
    hops = [h for h in journey.hops if h.broker == "rabbit" and h.consume and h.consume.dlq is None]
    if not hops:
        return
    from qa_mcp.watchers.hub import get_hub

    try:
        watcher = await get_hub().open_rabbit(environment, resolver)
    except Exception as exc:
        journey.notes.append(f"rabbit dead-letter discovery skipped: {exc}")
        return
    for hop in hops:
        assert hop.consume is not None and hop.topic is not None
        try:
            target = await asyncio.to_thread(watcher.dead_letter_target, hop.consume.group)
        except Exception as exc:
            journey.notes.append(f"rabbit dead-letter discovery for {hop.consume.group}: {exc}")
            continue
        if target is None:
            continue
        exchange, key = target
        hop.consume = hop.consume.model_copy(update={"dlq": [f"{exchange}/{key or hop.topic}"]})
        journey.notes.append(f"dead_letter: {hop.consume.group} → {exchange}/{key or hop.topic}")


def cap_seconds(journey: Plan, step: Step) -> float:
    """`auto`: longest root-to-leaf sum of hop `within` (with overrides) + 30s, min 60s."""
    from qa_mcp.engine.suite import parse_duration

    if step.journey_cap != "auto":
        return parse_duration(step.journey_cap)
    by_id = {hop.id: hop for hop in journey.hops}
    longest: dict[str, float] = {}
    for hop in journey.hops:  # parents come before children in plan order
        spec = hop.write or hop.publish or hop.consume
        within = step.journey_overrides.get(hop.label) or (spec.within if spec else "10s")
        parent = longest.get(hop.parent, 0.0) if hop.parent in by_id else 0.0
        longest[hop.id] = parent + parse_duration(within)
    return max(60.0, max(longest.values(), default=0.0) + 30.0)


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
    await _discover_rabbit_dead_letters(journey, environment, resolver)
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
        cap_s = min(cap_seconds(prepared.plan, step), HARD_CAP_S)
        deadline = started + cap_s
        while True:
            from qa_mcp.correlation import apply as correlate

            events = correlate(await _events(prepared.armed), prepared.environment.correlation)
            offsets: dict[str, dict[tuple[str, int], int]] = {}
            if prepared.armed.kafka is not None:
                for group in evaluator.groups("kafka"):
                    offsets[group] = await committed_offsets(prepared.armed, group)
            now = time.monotonic()
            if evaluator.step(events, offsets, now) or now > deadline:
                break
            await asyncio.sleep(0.2)
        if not evaluator.done():
            evaluator.stop_at_cap(f"{cap_s:.0f}s")
    hops = evaluator.summary()
    found = infra.check(
        prepared.armed.cursors,
        prepared.armed.errors,
        datetime.fromtimestamp(prepared.armed.since, UTC),
        datetime.now(UTC),
    )
    planned = {hop.id: hop for hop in prepared.plan.hops}
    unverifiable: dict[str, str] = {}
    for hop in hops:
        if hop.status not in {"timeout", "still_running"} or not found:
            continue
        spec = planned.get(hop.id)
        if spec is None:
            continue
        problem = found.for_hop(
            spec.kind,
            spec.broker,
            infra_source(spec),
            spec.consume.group if spec.consume is not None else None,
        )
        if problem:
            unverifiable[hop.id] = problem
            hop.detail = f"infra: {problem}" + (f"; {hop.detail}" if hop.detail else "")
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
        if hop.id in unverifiable:
            result.failures.append(
                Failure(kind="infra", detail=f"journey {hop.label}: not verifiable: {hop.detail}")
            )
        elif hop.status in {"failed", "timeout", "still_running"}:
            result.failures.append(
                Failure(kind="effect", detail=f"journey {hop.label}: {hop.status} {hop.detail}")
            )
    for note in prepared.plan.notes:
        result.effects.append(EffectReport(expectation=f"journey note {note}", met=True))
    result.ok = not result.failures


def infra_source(hop: Any) -> str | None:
    """The DB source name a `db` hop's events come from (matches the watcher name)."""
    if hop.write is None:
        return None
    from qa_mcp.watchers.hub import source_name

    return source_name(hop.write.source, hop.write.database)
