"""arm → the HTTP call already ran → collect until every expectation is met or the window ends."""

import asyncio
import re
import time
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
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
from qa_mcp.infra.docker import docker_logs
from qa_mcp.runner import infra
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.step import _render_value
from qa_mcp.runner.waits import scaled, wait_s
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import ChangeEvent, Cursor
from qa_mcp.watchers.hub import Hub, get_hub, source_name
from qa_mcp.watchers.kafka import KafkaWatcher, is_consumed
from qa_mcp.watchers.redis import ops_match


@dataclass
class Armed:
    cursors: list[tuple[Any, Cursor]]
    since: float
    kafka: KafkaWatcher | None
    logs: list[LogExpect]
    redis: dict[str, Any] = field(default_factory=dict)
    # Collection gaps persist for this arm. Current offsets can be re-read independently.
    errors: dict[str, str] = field(default_factory=dict)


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
        db_tables: dict[tuple[str, str | None], set[str]] = {}
        for expect in step.expect.db:
            key = (expect.source, expect.database)
            db_tables.setdefault(key, set()).add(expect.table)
        for expect in step.expect.db:
            tables = db_tables.pop((expect.source, expect.database), None)
            if tables is None:
                continue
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
                opened = await hub.open_postgres(
                    expect.source, environment, resolver, expect.database
                )
            if expect.database and kind != "postgres":
                raise ValueError(f"{expect.source}: `database` applies to postgres connections")
            cursors.append((opened, await opened.arm(sorted(tables))))
        if step.expect.kafka:
            kafka = await hub.open_kafka(environment, resolver)
            topics: list[str] = []
            for item in step.expect.kafka:
                topics.append(item.topic)
                topics.extend(dlq_topics(item))
            cursors.append((kafka, await kafka.arm(sorted(set(topics)))))
        redis_watchers: dict[str, Any] = {}
        by_connection: dict[str | None, list[str]] = {}
        for redis_item in step.expect.redis:
            by_connection.setdefault(redis_item.connection, []).append(
                str(_render_value(redis_item.key, context, secret))
            )
        for connection_name, keys in by_connection.items():
            redis = await hub.open_redis(environment, resolver, connection_name)
            redis_watchers[connection_name or redis.name] = redis
            cursors.append((redis, await redis.arm(keys)))
        acks = [item.queue for item in step.expect.rabbit if item.op == "ack" and item.queue]
        if acks:
            rabbit = await hub.open_rabbit(environment, resolver)
            cursors.append((rabbit, await rabbit.arm(acks)))
        bindings: list[str] = []
        for rabbit_item in step.expect.rabbit:
            if rabbit_item.op == "publish":
                bindings.append(f"{rabbit_item.exchange}/{rabbit_item.routing_key}")
                bindings.extend(rabbit_item.dlq)
        if bindings:
            tap = await hub.open_rabbit_tap(environment, resolver)
            cursors.append((tap, await tap.arm(sorted(set(bindings)))))
        if step.expect.nats:
            nats_watcher = await hub.open_nats(environment, resolver)
            cursors.append(
                (
                    nats_watcher,
                    await nats_watcher.arm(
                        sorted(
                            {item.subject for item in step.expect.nats}
                            | {dlq for item in step.expect.nats for dlq in item.dlq}
                        ),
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
    return Armed(
        cursors=cursors,
        since=time.time(),
        kafka=kafka,
        logs=list(step.expect.logs),
        redis=redis_watchers,
    )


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
    full_window = (
        any(item.count is not None for item in step.expect.db)
        or any(log.no_match for log in step.expect.logs)
        or any(dlq_topics(k) for k in step.expect.kafka)
        or any(n.dlq for n in step.expect.nats)
        or any(r.dlq for r in step.expect.rabbit)
    )
    quiet = 0
    reports: list[EffectReport] = []
    from qa_mcp.correlation import apply as correlate

    while True:
        events = correlate(await _events(armed), environment.correlation)
        events = await _redis_state(armed, step, events, context, secret)
        by_group: dict[str, dict[tuple[str, int], int]] = {}
        if armed.kafka is not None:
            groups = {item.consumed_by for item in step.expect.kafka if item.consumed_by}
            for group in groups:
                by_group[group] = await committed_offsets(armed, group)
        reports = evaluate(
            step,
            events,
            result.trace_id,
            context,
            secret,
            {},
            by_group=by_group,
            strict=environment.strict_correlation or environment.strict_evidence,
        )
        positive = [item for item in reports if not item.expectation.endswith(" dlq")]
        if all(item.met for item in positive):
            quiet += 1
            dlq_hit = any(not item.met for item in reports if item.expectation.endswith(" dlq"))
            if dlq_hit or (quiet >= 2 and not full_window):
                break
        else:
            quiet = 0
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(0.1)
    result.effects = reports
    found = infra.check(
        armed.cursors, armed.errors, datetime.fromtimestamp(armed.since, UTC), datetime.now(UTC)
    )
    reported: set[str] = set()
    for report in reports:
        problem = found.for_label(report.expectation)
        if report.expectation.endswith(" dlq") and report.matched:
            problem = None
        if problem:
            report.met = False
            report.unavailable = problem
            if problem in reported:
                continue
            reported.add(problem)
            result.failures.append(
                Failure(kind="infra", detail=f"{report.expectation} not verifiable: {problem}")
            )
        elif report.unavailable:
            result.failures.append(
                Failure(kind="unverified", detail=f"{report.expectation}: {report.unavailable}")
            )
        elif not report.met:
            result.failures.append(Failure(kind="effect", detail=f"{report.expectation} not met"))
    result.ok = not result.failures


async def committed_offsets(armed: Armed, group: str) -> dict[tuple[str, int], int]:
    """Committed offsets for `group`; a read error is kept on `armed.errors` so an unmet
    consumed_by is reported as infra, not as "not consumed"."""
    assert armed.kafka is not None
    key = f"kafka consumed_by {group}"
    checked = getattr(armed.kafka, "committed_checked", None)
    if checked is None:
        return dict(await armed.kafka.committed(group))
    found, error = await checked(group)
    if error:
        armed.errors[key] = error
    else:
        armed.errors.pop(key, None)
    return dict(found)


async def _redis_state(
    armed: Armed,
    step: Step,
    events: list[ChangeEvent],
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> list[ChangeEvent]:
    """For Redis expectations that check a value, hash field or TTL, read the key's current
    state into the event (`after`) so evaluate() can compare it."""
    wanted = [item for item in step.expect.redis if item.needs_state()]
    if not wanted or not armed.redis:
        return events
    from qa_mcp.watchers.redis import _matches

    out: list[ChangeEvent] = []
    cache: dict[tuple[str, str, str | None], dict[str, object]] = {}
    for event in events:
        if event.kind != "redis":
            out.append(event)
            continue
        state: dict[str, object] | None = None
        for item in wanted:
            pattern = str(_render_value(item.key, context, secret))
            if not _matches(event.entity, pattern):
                continue
            watcher = armed.redis.get(item.connection or event.source)
            if watcher is None:
                continue
            key = (event.source, event.entity, item.field)
            if key not in cache:
                try:
                    cache[key] = await watcher.inspect(event.entity, item.field)
                except Exception as exc:
                    cache[key] = {"error": str(exc)[:200]}
            state = {**(state or {}), **cache[key]}
        out.append(event.model_copy(update={"after": state}) if state else event)
    return out


async def _events(armed: Armed) -> list[ChangeEvent]:
    """Events from every armed watcher. One failing watcher does not hide the others: its
    error is kept on `armed.errors` and its expectations become infra failures."""
    now = datetime.now(UTC)
    found: list[ChangeEvent] = []
    for watcher, cursor in armed.cursors:
        key = infra.family(watcher)
        try:
            found.extend(await watcher.collect(cursor, now))
        except Exception as exc:
            name = getattr(watcher, "name", key)
            armed.errors[key] = f"collect from {name} failed: {type(exc).__name__}: {exc}"[:400]
            continue
        for (_stream, durable), problem in dict(getattr(watcher, "ack_errors", {})).items():
            armed.errors[f"{key} consumed_by {durable}"] = problem
        if key == "nats":
            for durable_key in [k for k in armed.errors if k.startswith("nats consumed_by ")]:
                durable = durable_key.removeprefix("nats consumed_by ")
                if not any(d == durable for _, d in getattr(watcher, "ack_errors", {})):
                    armed.errors.pop(durable_key, None)
    for expect in armed.logs:
        try:
            found.extend(await docker_logs(expect.container, armed.since, limit=1000))
        except Exception as exc:
            armed.errors["logs"] = f"docker logs {expect.container}: {exc}"[:400]
    return found


def collect_window(step: Step, environment: Environment) -> float:
    """The longest wait any expectation on this step asks for (seconds)."""
    durations = [scaled(2.0)]
    durations.extend(wait_s(item.within) for item in step.expect.kafka)
    durations.extend(wait_s(item.within) for item in step.expect.nats)
    for item in step.expect.db:
        if item.within:
            durations.append(wait_s(item.within))
        else:
            connection = environment.connections.get(item.source)
            if connection is not None and connection.kind == "cdc":
                durations.append(scaled(10.0))
    durations.extend(wait_s(item.within) for item in step.expect.rabbit)
    return max(durations)


# The running environment's `kafka_dlq` template; execute_scenario sets it per scenario task.
DLQ_TEMPLATE: ContextVar[str] = ContextVar("qa_mcp_kafka_dlq", default="{topic}.dlq")


def default_dlq(topic: str) -> str:
    """The dead-letter topic for `topic` when none is configured (Environment.kafka_dlq)."""
    return DLQ_TEMPLATE.get().replace("{topic}", topic)


def dlq_topics(expect: KafkaExpect) -> list[str]:
    return list(expect.dlq) if expect.dlq is not None else [default_dlq(expect.topic)]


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
    by_group: dict[str, dict[tuple[str, int], int]] | None = None,
) -> list[EffectReport]:
    reports: list[EffectReport] = []
    for db_expect in step.expect.db:
        report = _db(db_expect, events, trace_id, context, secret, strict)
        if db_expect.count != 0:
            report.stage = "database"
        reports.append(report)
    for kafka_expect in step.expect.kafka:
        group_offsets = (
            offsets if by_group is None else by_group.get(kafka_expect.consumed_by or "", {})
        )
        report, originals = _kafka(
            kafka_expect, events, trace_id, context, secret, group_offsets, strict
        )
        report.stage = "consume" if kafka_expect.consumed_by else "publish"
        report.published = bool(originals)
        reports.append(report)
        reports.append(
            dead_letter(
                f"kafka {kafka_expect.topic} dlq",
                "kafka",
                dlq_topics(kafka_expect),
                events,
                trace_id,
                originals,
            )
        )
    for redis_expect in step.expect.redis:
        reports.append(_redis(redis_expect, events, trace_id, context, secret, strict))
    for rabbit_expect in step.expect.rabbit:
        if rabbit_expect.op == "publish":
            report, originals = _rabbit_publish(
                rabbit_expect, events, trace_id, context, secret, strict
            )
            report.stage = "publish"
            report.published = bool(originals)
            reports.append(report)
            if rabbit_expect.dlq:
                reports.append(
                    dead_letter(
                        f"rabbit {rabbit_expect.exchange}/{rabbit_expect.routing_key} dlq",
                        "rabbit",
                        rabbit_expect.dlq,
                        events,
                        trace_id,
                        originals,
                    )
                )
        else:
            reports.append(_rabbit(rabbit_expect, events))
    for nats_expect in step.expect.nats:
        report = _nats(nats_expect, events, trace_id, context, secret, strict)
        report.stage = "consume" if nats_expect.consumed_by else "publish"
        report.published = bool(report.matched)
        reports.append(report)
        if nats_expect.dlq:
            originals = [
                e for e in events if e.kind == "nats" and _identity(e) in set(report.matched)
            ]
            reports.append(
                dead_letter(
                    f"nats {nats_expect.subject} dlq",
                    "nats",
                    nats_expect.dlq,
                    events,
                    trace_id,
                    originals,
                )
            )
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
    label = f"{source_name(expect.source, expect.database)} {expect.table} {expect.op}"
    pool = [
        event
        for event in events
        if event.kind == "db"
        and event.source == source_name(expect.source, expect.database)
        and entity_is(event.entity, expect.table)
        and event.op == expect.op
    ]
    narrowed = _narrow(pool, trace_id, strict, correlated=bool(expect.match))
    rendered = _render_value(expect.match, context, secret)
    candidates = [
        event for event in pool if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    matched = [event for event in narrowed if event in candidates]
    met = bool(matched) if expect.count is None else len(matched) == expect.count
    if expect.delta:
        met = met and bool(matched) and all(_delta(event, expect.delta) for event in matched)
    report = _report(
        label, met, matched, [event for event in pool if event not in matched], trace_id
    )
    if (
        (expect.count is not None or not matched)
        and any(not event.trace_id and event not in matched for event in candidates)
        and (not matched or met)
    ):
        report.met = False
        report.unavailable = "matching untraced changes prevent reliable attribution"
    missing = _missing_old_values(expect, pool, matched, rendered)
    if missing:
        report.met = False
        report.unavailable = (
            f"the change stream has no old value for {', '.join(missing)}; "
            f"on Postgres run ALTER TABLE {expect.table} REPLICA IDENTITY FULL"
        )
    return report


def _missing_old_values(
    expect: DbExpect, pool: list[ChangeEvent], matched: list[ChangeEvent], rendered: object
) -> list[str]:
    """Columns this check needs from the old row that the source did not send.

    Postgres logical decoding (wal2json, Debezium) sends only the primary key of the old row
    unless the table has REPLICA IDENTITY FULL. Without the value, a `delta` or a DELETE
    `match` is neither met nor broken: it can't be verified."""
    if expect.op == "UPDATE" and expect.delta:
        if expect.count is not None and len(matched) != expect.count:
            return []  # already a demonstrated mismatch
        return sorted(
            {
                key
                for event in matched
                for key in expect.delta
                if key in (event.after or {}) and key not in (event.before or {})
            }
        )
    if expect.op == "DELETE" and isinstance(rendered, dict) and not matched:
        found: set[str] = set()
        for event in pool:
            row = event.before or {}
            absent = {str(key) for key in rendered if str(key) not in row}
            known = {key: value for key, value in rendered.items() if str(key) in row}
            if absent and _fields(event, known):  # the columns we do have don't rule it out
                found |= absent
        return sorted(found)
    return []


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
    narrowed = _narrow(pool, trace_id, strict, correlated=bool(expect.match))
    rendered = _render_value(expect.match, context, secret)
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    if expect.schema_:
        label += " schema"
        from qa_mcp.spec.asyncapi import payload_matches

        matched = [event for event in matched if payload_matches(expect.topic, event.after)]
    met = bool(matched)
    if matched and expect.consumed_by:
        met = all(_message_consumed(event, offsets) for event in matched)
    report = _report(
        label, met, matched, [event for event in pool if event not in matched], trace_id
    )
    return report, matched


def dead_letter_hits(
    kind: str,
    destinations: list[str],
    events: list[ChangeEvent],
    trace_id: str,
    originals: list[ChangeEvent],
) -> list[ChangeEvent]:
    """Dead-lettered copies of our message on Kafka topics, NATS subjects, or RabbitMQ
    "exchange/routing_key" destinations: same trace id, or the same payload."""
    wanted = set(destinations)
    payloads = [event.after for event in originals if event.after]
    hits: list[ChangeEvent] = []
    for event in events:
        if event.kind != kind:
            continue
        where = event.entity
        if kind == "rabbit":
            where = f"{(event.raw or {}).get('exchange')}/{event.entity}"
        if where not in wanted:
            continue
        if (trace_id and event.trace_id == trace_id) or (
            event.after is not None and event.after in payloads
        ):
            hits.append(event)
    return hits


def dead_letter(
    label: str,
    kind: str,
    destinations: list[str],
    events: list[ChangeEvent],
    trace_id: str,
    originals: list[ChangeEvent],
) -> EffectReport:
    bad = dead_letter_hits(kind, destinations, events, trace_id, originals)
    return _report(label, not bad, bad, [])


def _rabbit_publish(
    expect: RabbitExpect,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    strict: bool,
) -> tuple[EffectReport, list[ChangeEvent]]:
    label = f"rabbit {expect.exchange}/{expect.routing_key} publish"
    pool = [
        event
        for event in events
        if event.kind == "rabbit"
        and event.op == "publish"
        and event.entity == expect.routing_key
        and (event.raw or {}).get("exchange") == expect.exchange
    ]
    narrowed = _narrow(pool, trace_id, strict, correlated=bool(expect.match))
    rendered = _render_value(expect.match, context, secret) if expect.match else {}
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    report = _report(
        label, bool(matched), matched, [event for event in pool if event not in matched], trace_id
    )
    return report, matched


def _redis(
    expect: RedisExpect,
    events: list[ChangeEvent],
    trace_id: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    strict: bool = False,
) -> EffectReport:
    from qa_mcp.watchers.redis import _matches

    key = str(_render_value(expect.key, context, secret))
    label = f"redis {key} {expect.op}"
    if expect.connection:
        label = f"redis {expect.connection}:{key} {expect.op}"
    if expect.field is not None:
        label += f" field {expect.field}"
    if expect.value is not None:
        label += f" = {expect.value}"
    if expect.ttl_min is not None or expect.ttl_max is not None:
        low = "" if expect.ttl_min is None else str(expect.ttl_min)
        high = "" if expect.ttl_max is None else str(expect.ttl_max)
        label += f" ttl {low}..{high}"
    pool = [
        event
        for event in events
        if event.kind == "redis"
        and _matches(event.entity, key)
        and ops_match(expect.op, event.op)
        and (expect.connection is None or event.source == expect.connection)
    ]
    expected_value = (
        _render_value(expect.value, context, secret) if expect.value is not None else None
    )
    pool = [event for event in pool if _redis_state_ok(expect, event, expected_value)]
    matched = _narrow(pool, trace_id, strict)
    return _report(
        label, bool(matched), matched, [event for event in pool if event not in matched], trace_id
    )


def _redis_state_ok(expect: RedisExpect, event: ChangeEvent, expected: object) -> bool:
    if not expect.needs_state():
        return True
    state = event.after or {}
    if expected is not None and not _values_equal(state.get("value"), expected):
        return False
    ttl = state.get("ttl")
    if expect.ttl_min is not None and not (isinstance(ttl, int) and ttl >= expect.ttl_min):
        return False
    if expect.ttl_max is not None and not (isinstance(ttl, int) and 0 <= ttl <= expect.ttl_max):
        return False
    return not (expect.field is not None and state.get("value") is None)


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
        if event.kind == "nats"
        and event.entity == expect.subject
        and event.op == "publish"
        and (not expect.stream or (event.raw or {}).get("stream") == expect.stream)
    ]
    narrowed = _narrow(pool, trace_id, strict, correlated=bool(expect.match))
    rendered: object = {}
    if expect.match:
        rendered = _render_value(expect.match, context or {}, secret or (lambda alias: alias))
    matched = [
        event for event in narrowed if isinstance(rendered, dict) and _fields(event, rendered)
    ]
    met = bool(matched)
    if expect.consumed_by and expect.stream:
        from qa_mcp.watchers.nats import dead_lettered

        for event in matched:
            seq = (event.raw or {}).get("seq")
            if isinstance(seq, int) and dead_lettered(
                events, expect.stream, expect.consumed_by, seq
            ):
                met = False
    if met and expect.consumed_by:
        for event in matched:
            raw = event.raw or {}
            by = raw.get("consumed_by")
            acked = by.get(expect.consumed_by) if isinstance(by, dict) else raw.get("consumed")
            met = met and acked is True
    return _report(label, met, matched, [], trace_id)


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


def _narrow(
    events: list[ChangeEvent],
    trace_id: str,
    strict: bool = False,
    correlated: bool = True,
) -> list[ChangeEvent]:
    """Prefer events with this step's trace. Events traced to another step never match.

    Untraced events are accepted only when something else ties them to this step
    (`correlated`: the expectation has `match` fields, or the entity itself is specific, like
    a rendered Redis key) and strict correlation is off. Otherwise an untraced row from a
    concurrent test could pass for ours.
    """
    if not trace_id:
        return events
    own = [event for event in events if event.trace_id == trace_id]
    if own or strict or not correlated:
        return own
    return [event for event in events if not event.trace_id]


def _fields(event: ChangeEvent, match: dict[str, Any]) -> bool:
    row = event.after or event.before or {}
    return all(key in row and _values_equal(row[key], value) for key, value in match.items())


def _delta(event: ChangeEvent, expected: dict[str, int | float]) -> bool:
    before = event.before or {}
    after = event.after or {}
    for key, amount in expected.items():
        old, new = before.get(key), after.get(key)
        if not isinstance(old, int | float) or not isinstance(new, int | float):
            return False
        if isinstance(old, bool) or isinstance(new, bool) or new - old != amount:
            return False
    return True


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
    label: str,
    met: bool,
    matched: list[ChangeEvent],
    near: list[ChangeEvent],
    trace_id: str = "",
) -> EffectReport:
    return EffectReport(
        expectation=label,
        met=met,
        matched=[_identity(event) for event in matched[:20]],
        near_misses=[_identity(event) for event in near[:5]],
        correlation=correlation_tag(matched, trace_id)
        or ("untraced-rejected" if any(not event.trace_id for event in near) else ""),
    )


def correlation_tag(matched: list[ChangeEvent], trace_id: str) -> str:
    """`trace`: every match carries this step's trace. `untraced`: at least one match was
    accepted without a trace (only `match` fields tied it to this step). `""`: nothing matched."""
    if not matched:
        return ""
    if trace_id and all(event.trace_id == trace_id for event in matched):
        return "trace"
    return "untraced"


def _identity(event: ChangeEvent) -> str:
    raw = event.raw or {}
    if "id" in raw:
        return f"{event.source}:{raw['id']}"
    if "offset" in raw:
        return f"{event.entity}:{raw.get('partition')}:{raw.get('offset')}"
    return f"{event.source}:{event.seq}"
