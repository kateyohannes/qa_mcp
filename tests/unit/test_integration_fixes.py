"""Fixes from the first integration run: Kafka topics accumulate across arms, the post-load
sample waits for consumer lag to drain, and lag groups come from the service map."""

import asyncio
from pathlib import Path

import pytest
import yaml

import qa_mcp.watchers.kafka as kafka_module
from qa_mcp.config.models import Environment, ServiceMap
from qa_mcp.perf import runner

ROOT = Path(__file__).resolve().parents[2]


class _Cluster:
    def __init__(self, existing: set[str]) -> None:
        self.existing = existing

    def topics(self) -> set[str]:
        return set(self.existing)

    def partitions_for_topic(self, topic: str) -> set[int] | None:
        return {0} if topic in self.existing else None


class _Client:
    async def fetch_all_metadata(self) -> _Cluster:
        return _Cluster(_FakeConsumer.existing)


class _FakeConsumer:
    created: list[tuple[str, ...]] = []
    # Topics on the fake cluster. None of these tests may create one.
    existing: set[str] = {"order.created", "notification.sent", "order.dlq"}

    def __init__(self, *topics: str, **kwargs: object) -> None:
        self.topics = topics
        self._client = _Client()

    def subscribe(self, topics: list[str], listener: object = None) -> None:
        _FakeConsumer.created.append(tuple(topics))

    def assignment(self) -> set[object]:
        return set()

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def getmany(self, **kwargs: object) -> dict[object, object]:
        await asyncio.sleep(0.01)
        return {}


class _FakeAdmin:
    def __init__(self, **kwargs: object) -> None:
        return None

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None


async def test_second_arm_keeps_the_first_arms_topics(monkeypatch: pytest.MonkeyPatch) -> None:
    _FakeConsumer.created = []
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", _FakeConsumer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _FakeAdmin)
    watcher = kafka_module.KafkaWatcher("kafka_main", "x:1")
    await watcher._ensure({"order.created", "notification.sent"})
    await watcher._ensure({"order.created", "order.dlq"})
    await watcher.close()
    assert set(_FakeConsumer.created[-1]) == {"order.created", "notification.sent", "order.dlq"}


async def test_missing_topics_are_not_subscribed_until_they_exist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Subscribing makes aiokafka ask the broker to auto-create the topic: never for a missing one.
    _FakeConsumer.created = []
    monkeypatch.setattr(_FakeConsumer, "existing", {"order.created"})
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", _FakeConsumer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _FakeAdmin)
    watcher = kafka_module.KafkaWatcher("kafka_main", "x:1")
    await watcher._ensure({"order.created", "order.created.DLT"})
    assert _FakeConsumer.created[-1] == ("order.created",)
    assert watcher.missing_topics() == {"order.created.DLT"}
    # The service creates it later: picked up, and read from its first message.
    monkeypatch.setattr(_FakeConsumer, "existing", {"order.created", "order.created.DLT"})
    assert watcher._consumer is not None
    await watcher._refresh_missing(watcher._consumer)  # type: ignore[arg-type]
    await watcher.close()
    assert set(_FakeConsumer.created[-1]) == {"order.created", "order.created.DLT"}
    assert watcher._appeared == {"order.created.DLT"}


async def test_arm_adds_no_implicit_dlq(monkeypatch: pytest.MonkeyPatch) -> None:
    _FakeConsumer.created = []
    monkeypatch.setattr(kafka_module, "AIOKafkaConsumer", _FakeConsumer)
    monkeypatch.setattr(kafka_module, "AIOKafkaAdminClient", _FakeAdmin)
    watcher = kafka_module.KafkaWatcher("kafka_main", "x:1")
    await watcher._ensure({"notification.sent"})
    await watcher.close()
    assert _FakeConsumer.created[-1] == ("notification.sent",)


def test_dead_letter_name_follows_the_environment() -> None:
    from qa_mcp.config.models import KafkaExpect
    from qa_mcp.journey.run import journey_dlq
    from qa_mcp.runner.side_effects import DLQ_TEMPLATE, dlq_topics

    token = DLQ_TEMPLATE.set("{topic}.DLT")
    try:
        assert dlq_topics(KafkaExpect(topic="orders")) == ["orders.DLT"]
        assert dlq_topics(KafkaExpect(topic="orders", dlq=["dead"])) == ["dead"]
        assert journey_dlq("kafka", "orders", None) == ["orders.DLT"]
    finally:
        DLQ_TEMPLATE.reset(token)
    with pytest.raises(ValueError, match="must contain"):
        Environment.model_validate(
            {"name": "x", "base_urls": {}, "connections": {}, "kafka_dlq": "dead-letters"}
        )


def test_lag_groups_come_from_the_map() -> None:
    service_map = ServiceMap.model_validate(
        yaml.safe_load((ROOT / "examples/service-map.yaml").read_text())
    )
    assert runner.flow_groups(service_map) == [
        ("notification-svc", "order.created"),
        ("payment-svc", "order.created"),
    ]
    assert runner.flow_groups(None) == []


async def test_drain_waits_for_lag_then_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    readings = iter([{"payment-svc": 178}, {"payment-svc": 40}, {"payment-svc": 0}])

    async def fake_lag(environment: object) -> dict[str, int | None]:
        return next(readings)

    monkeypatch.setattr(runner, "_lag", fake_lag)
    env = Environment.model_validate({"name": "p", "base_urls": {}, "connections": {}})
    result = await runner.drain(env, timeout_s=5, interval=0.01)
    assert result["drained"] is True
    assert result["lag_before"] == {"payment-svc": 178}
    assert result["lag_after"] == {"payment-svc": 0}


async def test_drain_gives_up_with_the_lag_figures(monkeypatch: pytest.MonkeyPatch) -> None:
    async def stuck(environment: object) -> dict[str, int | None]:
        return {"payment-svc": 178}

    monkeypatch.setattr(runner, "_lag", stuck)
    env = Environment.model_validate({"name": "p", "base_urls": {}, "connections": {}})
    result = await runner.drain(env, timeout_s=0.05, interval=0.01)
    assert result["drained"] is False and result["lag_after"] == {"payment-svc": 178}


def test_testbed_postgres_allows_pgoutput_for_debezium() -> None:
    compose = yaml.safe_load((ROOT / "testbed/docker-compose.yml").read_text())
    command = " ".join(compose["services"]["postgres"]["command"])
    assert "pgoutput" in command
    connector = (ROOT / "testbed/debezium/postgres-connector.json").read_text()
    assert '"plugin.name": "pgoutput"' in connector
