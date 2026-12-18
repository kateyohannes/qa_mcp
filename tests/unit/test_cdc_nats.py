"""CDC topic names and a NATS consumer that never acks."""

from datetime import UTC, datetime

from qa_mcp.config.models import NatsExpect
from qa_mcp.runner.side_effects import _nats
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.cdc import CdcWatcher, cdc_topic
from qa_mcp.watchers.nats import mark_consumed


def test_table_maps_to_a_debezium_topic() -> None:
    assert cdc_topic("cdc", "APP.ORDERS") == "cdc.APP.ORDERS"
    watcher = CdcWatcher("pg_cdc", "", prefix="cdc", trace_column="trace_id")
    event = watcher.accept(
        {
            "payload": {
                "op": "c",
                "source": {"schema": "public", "table": "orders"},
                "after": {"id": 1, "trace_id": "abc"},
                "ts_ms": 1_700_000_000_000,
            }
        }
    )
    assert event.entity == "public.orders"
    assert event.op == "INSERT"
    assert event.trace_id == "abc"
    assert event.source == "pg_cdc"


def test_unacked_nats_message_fails_consumed_by() -> None:
    event = ChangeEvent(
        source="nats_main",
        kind="nats",
        entity="orders.created",
        op="publish",
        ts=datetime.now(UTC),
    )
    mark_consumed(event, ack_floor=3, seq=9)
    expect = NatsExpect(subject="orders.created", stream="orders", consumed_by="payment")
    report = _nats(expect, [event])
    assert report.met is False
    mark_consumed(event, ack_floor=9, seq=9)
    assert _nats(expect, [event]).met is True


def test_cdc_collect_respects_offset_floors_and_topics() -> None:
    from qa_mcp.watchers.base import Cursor

    watcher = CdcWatcher("pg_cdc", "", prefix="cdc")
    envelope = {
        "payload": {
            "op": "c",
            "source": {"schema": "public", "table": "orders"},
            "after": {"id": 1},
            "ts_ms": 1_700_000_000_000,
        }
    }
    watcher.accept(envelope, topic="cdc.public.orders", partition=0, offset=4)
    cursor = Cursor(
        watcher="pg_cdc",
        position={"seq": 0, "topics": ["cdc.public.orders"], "floors": {"cdc.public.orders:0": 5}},
    )
    assert watcher.ring.seq == 1
    old = watcher.ring.since(0)
    assert old and old[0].raw is not None and old[0].raw["offset"] == 4
    import asyncio

    assert asyncio.run(watcher.collect(cursor, datetime.now(UTC))) == []
    watcher.accept(envelope, topic="cdc.public.orders", partition=0, offset=5)
    watcher.accept(envelope, topic="cdc.public.payments", partition=0, offset=9)
    found = asyncio.run(watcher.collect(cursor, datetime.now(UTC)))
    assert [event.raw["offset"] for event in found if event.raw] == [5]
