"""arm → the HTTP call already ran → collect until every expectation is met or the window ends."""

import asyncio
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from qa_mcp.config.models import (
    DbExpect,
    Environment,
    KafkaExpect,
    LogExpect,
    NatsExpect,
    RabbitExpect,
    RedisExpect,
    Step,
)
from qa_mcp.engine.suite import parse_duration
from qa_mcp.infra.docker import docker_logs
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.step import _render_value
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import ChangeEvent, Cursor
from qa_mcp.watchers.hub import Hub, get_hub
from qa_mcp.watchers.kafka import KafkaWatcher, is_consumed
from qa_mcp.watchers.redis import ops_match


@dataclass
class Armed:
    cursors: list[tuple[Any, Cursor]]
    since: float
    kafka: KafkaWatcher | None
    logs: list[LogExpect]


def has_side_effects(step: Step) -> bool:
    expect = step.expect
    return bool(
        expect.db or expect.kafka or expect.redis or expect.rabbit or expect.nats or expect.logs
    )


async def arm_side_effects(
    step: Step,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
    hub: Hub | None = None,
) -> Armed:
    hub = hub or get_hub()
    cursors: list[tuple[Any, Cursor]] = []
    kafka: KafkaWatcher | None = None
    try:
        for expect in step.expect.db:
            kind = environment.connections[expect.source].kind
            opened: Any
            if kind == "mongo":
                opened = await hub.open_mongo(expect.source, environment, resolver)
            elif kind == "mysql":
                opened = await hub.open_mysql(expect.source, environment, resolver)
            elif kind in {"oracle", "oracle_poll"}:
                opened = await hub.open_oracle(expect.source, environment, resolver)
            elif kind == "cdc":
                opened = await hub.open_cdc(expect.source, environment, resolver)
            else:
                opened = await hub.open_postgres(expect.source, environment, resolver)
            cursors.append((opened, await opened.arm([expect.table])))
        if step.expect.kafka:
            kafka = await hub.open_kafka(environment, resolver)
            topics: list[str] = []
            for item in step.expect.kafka:
                topics.append(item.topic)
                topics.extend(dlq_topics(item))
            cursors.append((kafka, await kafka.arm(sorted(set(topics)))))
        if step.expect.redis:
            redis = await hub.open_redis(environment, resolver)
            keys = [str(_render_value(item.key, context, secret)) for item in step.expect.redis]
            cursors.append((redis, await redis.arm(keys)))
        if step.expect.rabbit:
            rabbit = await hub.open_rabbit(environment, resolver)
            cursors.append((rabbit, await rabbit.arm([item.queue for item in step.expect.rabbit])))
        if step.expect.nats:
            nats_watcher = await hub.open_nats(environment, resolver)
            cursors.append(
                (
                    nats_watcher,
                    await nats_watcher.arm(
                        [item.subject for item in step.expect.nats],
                        streams=[item.stream for item in step.expect.nats if item.stream],
                        consumers=[
                            (item.stream, item.consumed_by)
                            for item in step.expect.nats
                            if item.stream and item.consumed_by
                        ],
                    ),
                )
            )
    except Exception as exc:
        raise RuntimeError(f"watcher arm failed: {exc}") from exc
    return Armed(cursors=cursors, since=time.time(), kafka=kafka, logs=list(step.expect.logs))


async def collect_side_effects(
    armed: Armed,
    step: Step,
    result: StepResult,
    environment: Environment,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> None:
    window = collect_window(step, environment)
    deadline = time.monotonic() + window
    quiet = 0
    reports: list[EffectReport] = []
    while True:
        events = await _events(armed)
        offsets: dict[tuple[str, int], int] = {}
        if armed.kafka is not None:
            groups = {item.consumed_by for item in step.expect.kafka if item.consumed_by}
            for group in groups:
                offsets.update(await armed.kafka.committed(group))
        reports = evaluate(
            step,
            events,
            result.trace_id,
            context,
            secret,
            offsets,
            strict=environment.strict_correlation,
        )
        positive = [item for item in reports if not item.expectation.endswith(" dlq")]
        if all(item.met for item in positive):
            quiet += 1
            dlq_hit = any(not item.met for item in reports if item.expectation.endswith(" dlq"))
            if dlq_hit or quiet >= 2:
                break
        else:
            quiet = 0
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(0.1)
    result.effects = reports
    for report in reports:
        if not report.met:
            result.failures.append(Failure(kind="effect", detail=f"{report.expectation} not met"))
    result.ok = not result.failures


async def _events(armed: Armed) -> list[ChangeEvent]:
    now = datetime.now(UTC)
    found: list[ChangeEvent] = []
    for watcher, cursor in armed.cursors:
        found.extend(await watcher.collect(cursor, now))
    for expect in armed.logs:
        found.extend(await docker_logs(expect.container, armed.since, limit=1000))
    return found


def collect_window(step: Step, environment: Environment) -> float:
    """The longest wait any expectation on this step asks for (seconds)."""
    durations = [2.0]
    durations.extend(parse_duration(item.within) for item in step.expect.kafka)
    durations.extend(parse_duration(item.within) for item in step.expect.nats)
    for item in step.expect.db:
        if item.within:
            durations.append(parse_duration(item.within))
        else:
            connection = environment.connections.get(item.source)
            if connection is not None and connection.kind == "cdc":
                durations.append(10.0)
    if step.expect.rabbit:
        durations.append(12.0)
    return max(durations)


def dlq_topics(expect: KafkaExpect) -> list[str]:
    return list(expect.dlq) if expect.dlq is not None else [f"{expect.topic}.dlq"]


def entity_is(entity: str, table: str) -> bool:
    """`orders` matches `orders`, `public.orders` and `PUBLIC.ORDERS` (CDC names are qualified)."""
    if entity == table:
        return True
    left, right = entity.lower(), table.lower()
    if left == right:
        return True
    return "." not in right and left.endswith("." + right)


def evaluate(
    step: Step,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    offsets: dict[tuple[str, int], int],
    *,
    strict: bool = False,
) -> list[EffectReport]:
    reports: list[EffectReport] = []
    for db_expect in step.expect.db:
        reports.append(_db(db_expect, events, trace_id, context, secret, strict))
    for kafka_expect in step.expect.kafka:
        report, originals = _kafka(kafka_expect, events, trace_id, context, secret, offsets, strict)
        reports.append(report)
        reports.append(_dlq(kafka_expect, events, trace_id, originals))
    for redis_expect in step.expect.redis:
        reports.append(_redis(redis_expect, events, trace_id, context, secret, strict))
    for rabbit_expect in step.expect.rabbit:
        reports.append(_rabbit(rabbit_expect, events))
    for nats_expect in step.expect.nats:
        reports.append(_nats(nats_expect, events, trace_id, context, secret, strict))
    for log_expect in step.expect.logs:
        reports.append(_logs(log_expect, events))
    return reports


def _db(
    expect: DbExpect,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    strict: bool = False,
) -> EffectReport:
    label = f"{expect.source} {expect.table} {expect.op}"
    pool = [
        event
        for event in events
        if event.kind == "db"
        and event.source == expect.source
        and entity_is(event.entity, expect.table)
        and event.op == expect.op
    ]
    narrowed = _narrow(pool, trace_id, strict)
    rendered = _render_value(expect.match, context, secret)
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    met = _count(matched, expect.count)
    return _report(label, met, matched, [event for event in pool if event not in matched])


def _kafka(
    expect: KafkaExpect,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    offsets: dict[tuple[str, int], int],
    strict: bool = False,
) -> tuple[EffectReport, list[ChangeEvent]]:
    label = f"kafka {expect.topic}"
    if expect.consumed_by:
        label += f" consumed_by {expect.consumed_by}"
    pool = [event for event in events if event.kind == "kafka" and event.entity == expect.topic]
    narrowed = _narrow(pool, trace_id, strict)
    rendered = _render_value(expect.match, context, secret)
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    if expect.schema_:
        label += " schema"
        from qa_mcp.spec.asyncapi import payload_matches

        matched = [event for event in matched if payload_matches(expect.topic, event.after)]
    met = False
    if matched:
        met = all(_message_consumed(event, offsets) for event in matched)
    report = _report(label, met, matched, [event for event in pool if event not in matched])
    return report, matched


def _dlq(
    expect: KafkaExpect,
    events: list[ChangeEvent],
    trace_id: str,
    originals: list[ChangeEvent],
) -> EffectReport:
    """A dead-lettered copy carries this step's trace_id or the same payload as our message."""
    label = f"kafka {expect.topic} dlq"
    topics = set(dlq_topics(expect))
    pool = [event for event in events if event.kind == "kafka" and event.entity in topics]
    payloads = [event.after for event in originals if event.after]
    bad = [
        event
        for event in pool
        if (trace_id and event.trace_id == trace_id)
        or (event.after is not None and event.after in payloads)
    ]
    return _report(label, not bad, bad, [])


def _redis(
    expect: RedisExpect,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    strict: bool = False,
) -> EffectReport:
    key = str(_render_value(expect.key, context, secret))
    label = f"redis {key} {expect.op}"
    pool = [
        event
        for event in events
        if event.kind == "redis" and event.entity == key and ops_match(expect.op, event.op)
    ]
    matched = _narrow(pool, trace_id, strict)
    return _report(label, bool(matched), matched, [event for event in pool if event not in matched])


def _nats(
    expect: NatsExpect,
    events: list[ChangeEvent],
    trace_id: str = "",
    context: dict[str, Any] | None = None,
    secret: Callable[[str], str] | None = None,
    strict: bool = False,
) -> EffectReport:
    label = f"nats {expect.subject}"
    if expect.consumed_by:
        label += f" consumed_by {expect.consumed_by}"
    pool = [
        event
        for event in events
        if event.kind == "nats" and event.entity == expect.subject and event.op == "publish"
    ]
    narrowed = _narrow(pool, trace_id, strict)
    rendered: object = {}
    if expect.match:
        rendered = _render_value(expect.match, context or {}, secret or (lambda alias: alias))
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    met = bool(matched)
    if expect.consumed_by:
        met = met and all(
            isinstance(event.raw, dict) and event.raw.get("consumed") is True for event in matched
        )
    return _report(label, met, matched, [])


def _rabbit(expect: RabbitExpect, events: list[ChangeEvent]) -> EffectReport:
    label = f"rabbit {expect.queue} {expect.op}"
    matched = [
        event
        for event in events
        if event.kind == "rabbit" and event.entity == expect.queue and event.op == expect.op
    ]
    return _report(label, bool(matched), matched, [])


def _logs(expect: LogExpect, events: list[ChangeEvent]) -> EffectReport:
    lines = [event for event in events if event.kind == "log" and event.entity == expect.container]
    if expect.no_match:
        label = f"logs {expect.container} no_match {expect.no_match}"
        pattern = re.compile(expect.no_match)
        bad = [event for event in lines if pattern.search(_line(event))]
        return _report(label, not bad, bad, [])
    label = f"logs {expect.container} match {expect.match}"
    pattern = re.compile(expect.match or "")
    good = [event for event in lines if pattern.search(_line(event))]
    return _report(label, bool(good), good, [])


def _message_consumed(event: ChangeEvent, offsets: dict[tuple[str, int], int]) -> bool:
    raw = event.raw or {}
    partition = raw.get("partition")
    offset = raw.get("offset")
    if not isinstance(partition, int) or not isinstance(offset, int):
        return False
    return is_consumed(offsets.get((event.entity, partition)), offset)


def _narrow(events: list[ChangeEvent], trace_id: str, strict: bool = False) -> list[ChangeEvent]:
    """Prefer events with this step's trace. Without strict, fall back to untraced events
    (then `match` fields must do the correlation). Events traced to another step never match."""
    if not trace_id:
        return events
    own = [event for event in events if event.trace_id == trace_id]
    if own or strict:
        return own
    return [event for event in events if not event.trace_id]


def _fields(event: ChangeEvent, match: dict[str, Any]) -> bool:
    row = event.after or event.before or {}
    return all(_values_equal(row.get(str(key)), value) for key, value in match.items())


def _count(matched: list[ChangeEvent], count: int | None) -> bool:
    if count is None:
        return bool(matched)
    if len(matched) == count:
        return True
    return len(matched) == 1 and _delta(matched[0]) == count


def _delta(event: ChangeEvent) -> int | None:
    before = event.before or {}
    after = event.after or {}
    deltas: list[int] = []
    for key, value in after.items():
        previous = before.get(key)
        if isinstance(previous, int) and isinstance(value, int) and previous != value:
            deltas.append(abs(value - previous))
    if len(deltas) == 1:
        return deltas[0]
    return None


def _values_equal(left: object, right: object) -> bool:
    if left == right:
        return True
    if isinstance(left, bool) or isinstance(right, bool):
        return False
    if isinstance(left, (int, float)) and isinstance(right, str):
        try:
            return left == type(left)(right)
        except ValueError:
            return False
    if isinstance(right, (int, float)) and isinstance(left, str):
        try:
            return right == type(right)(left)
        except ValueError:
            return False
    return False


def _line(event: ChangeEvent) -> str:
    after = event.after or {}
    value = after.get("line")
    return value if isinstance(value, str) else ""


def _report(
    label: str, met: bool, matched: list[ChangeEvent], near: list[ChangeEvent]
) -> EffectReport:
    return EffectReport(
        expectation=label,
        met=met,
        matched=[_identity(event) for event in matched[:20]],
        near_misses=[_identity(event) for event in near[:5]],
    )


def _identity(event: ChangeEvent) -> str:
    raw = event.raw or {}
    if "id" in raw:
        return f"{event.source}:{raw['id']}"
    if "offset" in raw:
        return f"{event.entity}:{raw.get('partition')}:{raw.get('offset')}"
    return f"{event.source}:{event.seq}"
