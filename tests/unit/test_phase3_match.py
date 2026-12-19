"""Matcher, Debezium envelopes, and watcher helpers. No services required."""

from datetime import UTC, datetime

from qa_mcp.config.models import Expect, Scenario, Step
from qa_mcp.runner.models import Failure
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.debezium import parse_debezium
from qa_mcp.watchers.kafka import is_consumed
from qa_mcp.watchers.nats import jetstream_consumed
from qa_mcp.watchers.redis import ops_match
from qa_mcp.watchers.ring import Ring


def _step() -> Step:
    return Step(
        name="buy",
        call="POST /orders",
        expect=Expect.model_validate(
            {
                "db": [
                    {
                        "source": "pg_main",
                        "table": "orders",
                        "op": "INSERT",
                        "match": {"event_id": "{{ event_id }}"},
                    },
                    {
                        "source": "pg_main",
                        "table": "seats",
                        "op": "UPDATE",
                        "count": 1,
                        "delta": {"available": -2},
                    },
                ],
                "kafka": [
                    {
                        "topic": "order.created",
                        "consumed_by": "payment-svc",
                        "within": "5s",
                        "dlq": ["order.dlq"],
                    }
                ],
                "redis": [{"key": "event:{{ event_id }}:available", "op": "decr"}],
                "logs": [{"container": "order-svc", "no_match": "ERROR|panic"}],
            }
        ),
    )


def _event(**kwargs: object) -> ChangeEvent:
    payload = {
        "source": "pg_main",
        "kind": "db",
        "entity": "orders",
        "op": "INSERT",
        "ts": datetime.now(UTC),
        "trace_id": "abc",
        "after": {"event_id": 42},
        "raw": {"id": 1},
    }
    payload.update(kwargs)
    return ChangeEvent.model_validate(payload)


def test_exact_match_count_delta_near_miss_and_log() -> None:
    step = _step()
    own = _event()
    other = _event(trace_id="other", after={"event_id": 7}, raw={"id": 2})
    seats = _event(
        entity="seats",
        op="UPDATE",
        before={"available": 100, "event_id": 42},
        after={"available": 98, "event_id": 42},
        raw={"id": 3},
    )
    redis = _event(
        source="redis_main",
        kind="redis",
        entity="event:42:available",
        op="decrby",
        raw={"id": 4},
    )
    published = _event(
        source="kafka_main",
        kind="kafka",
        entity="order.created",
        op="publish",
        after={"id": 9},
        raw={"offset": 4, "partition": 0, "id": "k"},
    )
    log = _event(
        source="docker",
        kind="log",
        entity="order-svc",
        op="log",
        after={"line": "INFO ok"},
        raw={"id": 5},
    )
    context = {"event_id": 42}
    reports = evaluate(
        step,
        [own, other, seats, redis, published, log],
        "abc",
        context,
        lambda alias: alias,
        {("order.created", 0): 5},
    )
    assert {item.expectation: item.met for item in reports} == {
        "pg_main orders INSERT": True,
        "pg_main seats UPDATE": True,
        "kafka order.created consumed_by payment-svc": True,
        "kafka order.created dlq": True,
        "redis event:42:available decr": True,
        "logs order-svc no_match ERROR|panic": True,
    }
    orders = next(item for item in reports if item.expectation == "pg_main orders INSERT")
    assert orders.matched == ["pg_main:1"]
    assert "pg_main:2" in orders.near_misses

    noisy = _event(
        source="docker",
        kind="log",
        entity="order-svc",
        op="log",
        after={"line": "ERROR boom"},
        raw={"id": 6},
    )
    failed = evaluate(
        step,
        [own, other, seats, redis, published, noisy],
        "abc",
        context,
        lambda alias: alias,
        {("order.created", 0): 5},
    )
    logs = next(item for item in failed if item.expectation.startswith("logs"))
    assert logs.met is False


def test_unconsumed_kafka_and_dlq_message() -> None:
    step = _step()
    published = _event(
        source="kafka_main",
        kind="kafka",
        entity="order.created",
        op="publish",
        after={"id": 9},
        raw={"offset": 4, "partition": 0},
    )
    dlq = _event(
        source="kafka_main",
        kind="kafka",
        entity="order.dlq",
        op="publish",
        after={"id": 9},
        trace_id=None,
        raw={"offset": 1, "partition": 0},
    )
    reports = evaluate(
        step,
        [published, dlq],
        "abc",
        {"event_id": 42, "order_id": 9},
        lambda alias: alias,
        {("order.created", 0): 4},
    )
    by_name = {item.expectation: item.met for item in reports}
    assert by_name["kafka order.created consumed_by payment-svc"] is False
    assert by_name["kafka order.created dlq"] is False


def test_debezium_envelope_and_offset_helpers() -> None:
    event = parse_debezium(
        {
            "payload": {
                "op": "u",
                "before": {"id": 1},
                "after": {"id": 1, "status": "paid"},
                "source": {"table": "PAYMENTS", "ts_ms": 1_700_000_000_000},
                "ts_ms": 1_700_000_000_000,
            }
        }
    )
    assert event.op == "UPDATE"
    assert event.entity == "PAYMENTS"
    assert event.after == {"id": 1, "status": "paid"}
    assert is_consumed(None, 1) is False
    assert is_consumed(5, 4) is True
    assert is_consumed(4, 4) is False
    assert ops_match("decr", "decrby")
    assert ops_match("decr", "incrby")
    assert ops_match("incr", "incrby")
    assert jetstream_consumed(10, 10) is True
    assert jetstream_consumed(9, 10) is False
    ring = Ring(maxlen=2)
    ring.append(event)
    ring.append(event)
    ring.append(event)
    assert len(ring) == 2
    assert len(ring.since(ring.seq - 1)) == 1


def test_effect_kind_is_distinct() -> None:
    failure = Failure(kind="effect", detail="redis event:42:available decr not met")
    assert failure.kind == "effect"
    assert Scenario(scenario="x", steps=[_step()]).steps[0].expect.redis
