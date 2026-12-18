"""End-to-end gap fixes: collect window, CDC table names, NATS match, generic DLQ,
strict correlation, and apply_map_patch on an unknown patch. No services required."""

from datetime import UTC, datetime

from qa_mcp.config.models import Environment, Expect, KafkaExpect, NatsExpect, Step
from qa_mcp.runner.side_effects import (
    _nats,
    collect_window,
    dlq_topics,
    entity_is,
    evaluate,
)
from qa_mcp.watchers.base import ChangeEvent


def _env(**extra: object) -> Environment:
    data: dict[str, object] = {
        "name": "t",
        "base_urls": {"svc": "http://svc"},
        "connections": {
            "pg_main": {"kind": "postgres", "url": "postgresql://x"},
            "pg_cdc": {"kind": "cdc", "url": "localhost:19092"},
        },
    }
    data.update(extra)
    return Environment.model_validate(data)


def _event(**fields: object) -> ChangeEvent:
    base: dict[str, object] = {"source": "s", "kind": "db", "entity": "e", "op": "INSERT"}
    base.update(fields)
    base.setdefault("ts", datetime.now(UTC))
    return ChangeEvent.model_validate(base)


def _step(expect: dict[str, object]) -> Step:
    return Step(name="s", call="POST /x", expect=Expect.model_validate(expect))


def test_nats_only_step_uses_its_within() -> None:
    step = _step({"nats": [{"subject": "a", "within": "8s"}]})
    assert collect_window(step, _env()) == 8.0


def test_cdc_db_step_waits_longer_by_default_and_within_overrides() -> None:
    assert (
        collect_window(_step({"db": [{"source": "pg_main", "table": "t", "op": "INSERT"}]}), _env())
        == 2.0
    )
    assert (
        collect_window(_step({"db": [{"source": "pg_cdc", "table": "t", "op": "INSERT"}]}), _env())
        == 10.0
    )
    step = _step({"db": [{"source": "pg_cdc", "table": "t", "op": "INSERT", "within": "20s"}]})
    assert collect_window(step, _env()) == 20.0


def test_rabbit_without_kafka_gets_its_window() -> None:
    assert collect_window(_step({"rabbit": [{"queue": "q"}]}), _env()) == 12.0


def test_cdc_qualified_table_names_match_plain_ones() -> None:
    assert entity_is("public.orders", "orders")
    assert entity_is("APP.ORDERS", "orders")
    assert entity_is("orders", "orders")
    assert entity_is("public.orders", "public.orders")
    assert not entity_is("public.orders_archive", "orders")
    assert not entity_is("billing.orders", "public.orders")


def test_cdc_event_satisfies_db_expectation_on_plain_table() -> None:
    step = _step(
        {"db": [{"source": "pg_cdc", "table": "orders", "op": "INSERT", "match": {"id": 7}}]}
    )
    event = _event(source="pg_cdc", entity="public.orders", after={"id": 7}, trace_id="t1")
    reports = evaluate(step, [event], "t1", {}, lambda a: a, {})
    assert reports[0].met is True


def test_nats_match_filters_other_messages() -> None:
    expect = NatsExpect(subject="orders", match={"order_id": "{{ order_id }}"})
    other = _event(kind="nats", entity="orders", op="publish", after={"order_id": 1})
    assert _nats(expect, [other], "", {"order_id": 2}, lambda a: a).met is False
    mine = _event(kind="nats", entity="orders", op="publish", after={"order_id": 2})
    assert _nats(expect, [other, mine], "", {"order_id": 2}, lambda a: a).met is True


def test_dlq_defaults_to_topic_dot_dlq_and_is_configurable() -> None:
    assert dlq_topics(KafkaExpect(topic="order.created")) == ["order.created.dlq"]
    assert dlq_topics(KafkaExpect(topic="a", dlq=["dead"])) == ["dead"]


def test_dlq_matches_by_payload_not_by_hardcoded_order_id() -> None:
    step = _step({"kafka": [{"topic": "pay.requested", "dlq": ["pay.dead"]}]})
    published = _event(
        kind="kafka",
        entity="pay.requested",
        op="publish",
        after={"ref": "A"},
        trace_id="t1",
        raw={"offset": 1, "partition": 0},
    )
    unrelated = _event(
        kind="kafka",
        entity="pay.dead",
        op="publish",
        after={"ref": "B"},
        raw={"offset": 1, "partition": 0},
    )
    reports = {
        r.expectation: r.met
        for r in evaluate(step, [published, unrelated], "t1", {}, lambda a: a, {})
    }
    assert reports["kafka pay.requested dlq"] is True
    dead = _event(
        kind="kafka",
        entity="pay.dead",
        op="publish",
        after={"ref": "A"},
        raw={"offset": 2, "partition": 0},
    )
    reports = {
        r.expectation: r.met for r in evaluate(step, [published, dead], "t1", {}, lambda a: a, {})
    }
    assert reports["kafka pay.requested dlq"] is False


def test_untraced_rows_need_match_fields_and_strict_rejects_them() -> None:
    # Changed on purpose (external gap #2): an untraced row used to pass with no `match`,
    # so any concurrent test's row could satisfy the expectation.
    bare = _step({"db": [{"source": "pg_main", "table": "orders", "op": "INSERT"}]})
    keyed = _step(
        {"db": [{"source": "pg_main", "table": "orders", "op": "INSERT", "match": {"id": 1}}]}
    )
    untraced = _event(source="pg_main", entity="orders", after={"id": 1})
    rejected = evaluate(bare, [untraced], "t1", {}, lambda a: a, {})[0]
    assert rejected.met is False and rejected.correlation == "untraced-rejected"
    accepted = evaluate(keyed, [untraced], "t1", {}, lambda a: a, {})[0]
    assert accepted.met is True and accepted.correlation == "untraced"
    assert evaluate(keyed, [untraced], "t1", {}, lambda a: a, {}, strict=True)[0].met is False


def test_other_steps_traced_rows_never_match() -> None:
    step = _step({"db": [{"source": "pg_main", "table": "orders", "op": "INSERT"}]})
    foreign = _event(source="pg_main", entity="orders", after={"id": 1}, trace_id="other")
    assert evaluate(step, [foreign], "t1", {}, lambda a: a, {})[0].met is False


def test_apply_map_patch_fails_fast_for_unknown_or_invalid_ids() -> None:
    from qa_mcp.approvals import _connect
    from qa_mcp.gitwatch.patch import apply_map_patch

    def pending_count() -> int:
        with _connect() as conn:
            return int(conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0])

    before = pending_count()
    missing = apply_map_patch("0123456789abcdef")
    assert missing["ok"] is False and "not found" in str(missing["error"])
    bad = apply_map_patch("../../etc/passwd")
    assert bad["ok"] is False
    assert pending_count() == before
