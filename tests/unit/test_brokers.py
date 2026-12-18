"""#3/#4/#9: journeys and expectations on NATS and RabbitMQ, per-broker dead letters, and the
RabbitMQ tap that reads bodies and routing keys."""

from datetime import UTC, datetime

import pytest

from qa_mcp.config.models import Expect, RabbitExpect, ServiceMap, Step
from qa_mcp.journey.evaluate import JourneyEvaluator
from qa_mcp.journey.planner import plan
from qa_mcp.journey.run import watch_list
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.nats import mark_consumed
from qa_mcp.watchers.rabbit import RabbitTapWatcher

TRACE = "c" * 32


def _ev(**fields: object) -> ChangeEvent:
    fields.setdefault("ts", datetime.now(UTC))
    return ChangeEvent.model_validate(fields)


def _map(broker: str) -> ServiceMap:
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
                "mailer": {
                    "on_consume": {
                        "orders.created": {
                            "group": "mailer",
                            "dlq": ["orders.dead"]
                            if broker != "rabbit"
                            else ["dlx/orders.created"],
                            "writes": [
                                {
                                    "source": "db",
                                    "table": "mails",
                                    "key": {"order_id": "$.event.id"},
                                }
                            ],
                        }
                    }
                },
            },
        }
    )


def _journey(broker: str) -> JourneyEvaluator:
    return JourneyEvaluator(
        plan(_map(broker), "orders", "POST /orders"),
        trace_id=TRACE,
        request={},
        response={"id": 5},
        context={},
        secret=str,
        started=0.0,
    )


def test_watch_list_arms_the_named_broker() -> None:
    nats = watch_list(plan(_map("nats"), "orders", "POST /orders"))
    assert not nats.kafka and nats.nats[0].stream == "ORDERS"
    assert any(item.consumed_by == "mailer" for item in nats.nats)
    rabbit = watch_list(plan(_map("rabbit"), "orders", "POST /orders"))
    ops = {(item.op, item.queue, item.exchange) for item in rabbit.rabbit}
    assert ("publish", None, "shop") in ops and ("ack", "mailer", None) in ops


def test_nats_journey_needs_the_durable_ack() -> None:
    evaluator = _journey("nats")
    msg = _ev(
        source="nats",
        kind="nats",
        entity="orders.created",
        op="publish",
        after={"id": 5},
        raw={"stream": "ORDERS", "seq": 9},
    )
    row = _ev(source="db", kind="db", entity="mails", op="INSERT", after={"order_id": 5})
    evaluator.step([msg, row], {}, now=0.5)
    assert evaluator.summary()[1].status == "pending"
    mark_consumed(msg, ack_floor=9, seq=9, durable="other")
    evaluator.step([msg, row], {}, now=0.6)
    assert evaluator.summary()[1].status == "pending"
    mark_consumed(msg, ack_floor=9, seq=9, durable="mailer")
    evaluator.step([msg, row], {}, now=0.7)
    assert [h.status for h in evaluator.summary()] == ["passed", "passed", "passed"]


def test_rabbit_journey_reads_the_tap_and_queue_acks() -> None:
    evaluator = _journey("rabbit")
    tap = RabbitTapWatcher("rabbit", "")
    msg = tap.accept("shop", "orders.created", b'{"id": 5}', {"traceparent": f"00-{TRACE}-x-01"})
    ack = _ev(source="rabbit", kind="rabbit", entity="mailer", op="ack", after={"ack": 3})
    row = _ev(source="db", kind="db", entity="mails", op="INSERT", after={"order_id": 5})
    evaluator.step([msg, ack, row], {}, now=0.5)
    statuses = [h.status for h in evaluator.summary()]
    assert statuses == ["passed", "passed", "passed"], evaluator.summary()
    assert "queue-level" in evaluator.summary()[1].matched[0]


@pytest.mark.parametrize("broker", ["kafka", "nats", "rabbit"])
def test_dead_lettered_message_fails_the_consume_hop(broker: str) -> None:
    evaluator = _journey(broker)
    raw: dict[str, object] = {"partition": 0, "offset": 1}
    if broker == "nats":
        raw = {"stream": "ORDERS", "seq": 9}
    if broker == "rabbit":
        raw = {"exchange": "shop"}
    msg = _ev(
        source="b", kind=broker, entity="orders.created", op="publish", after={"id": 5}, raw=raw
    )
    dead_raw: dict[str, object] = {"exchange": "dlx"} if broker == "rabbit" else {}
    dead = _ev(
        source="b",
        kind=broker,
        entity="orders.dead" if broker != "rabbit" else "orders.created",
        op="publish",
        after={"id": 5},
        raw=dead_raw,
    )
    evaluator.step([msg, dead], {}, now=0.5)
    consume = evaluator.summary()[1]
    assert consume.status == "failed" and "dead-lettered" in consume.detail


def test_rabbit_publish_expectation_matches_body_and_exchange() -> None:
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect(
            rabbit=[
                RabbitExpect(
                    op="publish",
                    exchange="shop",
                    routing_key="orders.created",
                    match={"id": 5},
                    dlq=["dlx/orders.created"],
                )
            ]
        ),
    )
    tap = RabbitTapWatcher("rabbit", "")
    other_exchange = tap.accept("audit", "orders.created", b'{"id": 5}')
    mine = tap.accept("shop", "orders.created", b'{"id": 5}')
    reports = {r.expectation: r for r in evaluate(step, [other_exchange, mine], "", {}, str, {})}
    assert reports["rabbit shop/orders.created publish"].met
    assert reports["rabbit shop/orders.created dlq"].met
    dead = tap.accept("dlx", "orders.created", b'{"id": 5}')
    reports = {r.expectation: r for r in evaluate(step, [mine, dead], "", {}, str, {})}
    assert reports["rabbit shop/orders.created dlq"].met is False


def test_nats_expectation_dead_letter_subject() -> None:
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect.model_validate({"nats": [{"subject": "orders", "dlq": ["orders.dead"]}]}),
    )
    msg = _ev(source="n", kind="nats", entity="orders", op="publish", after={"id": 1})
    dead = _ev(source="n", kind="nats", entity="orders.dead", op="publish", after={"id": 1})
    reports = {r.expectation: r.met for r in evaluate(step, [msg, dead], "", {}, str, {})}
    assert reports == {"nats orders": True, "nats orders dlq": False}


def test_rabbit_expect_shape_is_validated() -> None:
    with pytest.raises(ValueError):
        RabbitExpect(op="publish", routing_key="x")
    with pytest.raises(ValueError):
        RabbitExpect(op="ack")
