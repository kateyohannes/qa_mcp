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
        raw={"stream": "orders"},
        ts=datetime.now(UTC),
    )
    mark_consumed(event, ack_floor=3, seq=9, durable="payment")
    mark_consumed(event, ack_floor=9, seq=9, durable="other")
    expect = NatsExpect(subject="orders.created", stream="orders", consumed_by="payment")
    report = _nats(expect, [event])
    assert report.met is False
    mark_consumed(event, ack_floor=9, seq=9, durable="payment")
    assert _nats(expect, [event]).met is True
    assert not _nats(expect.model_copy(update={"stream": "different"}), [event]).met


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


class _Cluster:
    def __init__(self, layout: dict[str, set[int]]) -> None:
        self.layout = layout

    def topics(self) -> set[str]:
        return set(self.layout)

    def partitions_for_topic(self, topic: str) -> set[int] | None:
        return self.layout.get(topic) or None


class _Client:
    def __init__(self, layout: dict[str, set[int]]) -> None:
        self.layout = layout

    async def fetch_all_metadata(self) -> _Cluster:
        return _Cluster(self.layout)


class _Consumer:
    """Stale-cache consumer: partitions_for_topic() knows nothing, like aiokafka after topics()."""

    def __init__(self, layout: dict[str, set[int]]) -> None:
        self._client = _Client(layout)
        self.assigned: list[object] = []
        self.seeks: dict[object, int] = {}

    def partitions_for_topic(self, topic: str) -> None:
        return None

    async def end_offsets(self, tps: list[object]) -> dict[object, int]:
        return {tp: 7 for tp in tps}

    def assign(self, tps: list[object]) -> None:
        self.assigned = list(tps)

    def seek(self, tp: object, position: int) -> None:
        self.seeks[tp] = position


async def test_cdc_assigns_existing_topic_from_one_metadata_fetch() -> None:
    from qa_mcp.watchers.cdc import CdcWatcher

    watcher = CdcWatcher("pg_cdc", "")
    consumer = _Consumer({"cdc.public.orders": {0}, "cdc.public.payments": set()})
    watcher._consumer = consumer  # type: ignore[assignment]
    floors = await watcher._add_topics({"cdc.public.orders", "cdc.public.payments", "cdc.public.x"})
    assert floors == {"cdc.public.orders:0": 7}
    assert [tp.topic for tp in consumer.assigned] == ["cdc.public.orders"]  # type: ignore[attr-defined]
    # A topic without partitions yet, or not created yet, waits for the refresh.
    assert watcher._waiting == {"cdc.public.payments", "cdc.public.x"}


def test_cdc_topics_for_mysql_and_oracle_naming() -> None:
    from qa_mcp.watchers.cdc import cdc_topic

    assert cdc_topic("cdc", "orders") == "cdc.public.orders"
    assert cdc_topic("cdc", "orders", default_schema="shop") == "cdc.shop.orders"
    assert cdc_topic("cdc", "orders", default_schema="app", table_case="upper") == "cdc.APP.ORDERS"
    assert cdc_topic("cdc", "Sales.Orders", table_case="lower") == "cdc.sales.orders"


def test_mysql_events_are_named_by_database() -> None:
    from qa_mcp.watchers.cdc import CdcWatcher

    watcher = CdcWatcher("my_cdc", "", default_schema="shop")
    event = watcher.accept(
        {"op": "c", "after": {"id": 1}, "source": {"db": "shop", "table": "orders"}, "ts_ms": 1}
    )
    assert event.entity == "shop.orders"


def test_bad_table_case_is_refused() -> None:
    import pytest

    from qa_mcp.watchers.cdc import CdcWatcher

    with pytest.raises(ValueError, match="table_case"):
        CdcWatcher("x", "", table_case="title")
