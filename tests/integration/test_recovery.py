"""A dependency that goes away mid-run produces `infra`, and qa-mcp recovers without a
restart (docs/14-production-readiness.md, item 13). Pauses testbed containers briefly."""

import asyncio
import json
import subprocess
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from redis.asyncio import Redis

from qa_mcp.config.models import Environment, Expect, Step
from qa_mcp.runner.models import RedactedRequest, StepResult
from qa_mcp.runner.side_effects import Armed, collect_side_effects
from qa_mcp.watchers.kafka import KafkaWatcher
from qa_mcp.watchers.redis import RedisWatcher

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
BROKERS = "localhost:19092"


def _container(service: str) -> str:
    found = subprocess.run(
        ["docker", "compose", "-f", "testbed/docker-compose.yml", "ps", "-q", service],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if not found:
        pytest.skip(f"testbed service {service} is not running")
    return found


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], cwd=ROOT, check=True, capture_output=True)


async def _until(check: object, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():  # type: ignore[operator]
            return True
        await asyncio.sleep(0.25)
    return False


def _env() -> Environment:
    return Environment.model_validate({"name": "t", "base_urls": {}, "connections": {}})


async def _collect(watcher: object, cursor: object, step: Step, since: float) -> StepResult:
    armed = Armed(
        cursors=[(watcher, cursor)],  # type: ignore[list-item]
        since=since,
        kafka=watcher if isinstance(watcher, KafkaWatcher) else None,
        logs=[],
    )
    result = StepResult(name="s", ok=True, request=RedactedRequest(method="POST", url="/x"))
    await collect_side_effects(armed, step, result, _env(), {}, str)
    return result


async def test_kafka_outage_is_infra_then_recovers_without_losing_messages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("QA_MCP_WATCHER_PROBE_S", "1")
    container = _container("redpanda")
    topic = f"qa.recovery.{uuid.uuid4().hex[:8]}"
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKERS)
    await admin.start()
    await admin.create_topics([NewTopic(topic, 1, 1)])
    await admin.close()
    watcher = KafkaWatcher("kafka_main", BROKERS)
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect.model_validate({"kafka": [{"topic": topic, "within": "3s", "dlq": []}]}),
    )
    try:
        cursor = await watcher.arm([topic])
        since = time.time()
        _docker("pause", container)
        try:
            assert await _until(lambda: watcher.health.state == "reconnecting", 30)
            result = await _collect(watcher, cursor, step, since)
            assert [f.kind for f in result.failures] == ["infra"], result.failures
        finally:
            _docker("unpause", container)
        assert await _until(lambda: watcher.health.state == "running", 60)
        producer = AIOKafkaProducer(bootstrap_servers=BROKERS)
        await producer.start()
        try:
            await producer.send_and_wait(topic, json.dumps({"n": 1}).encode())
        finally:
            await producer.stop()
        cursor = await watcher.arm([topic])
        found = await watcher.collect(cursor, datetime.now(UTC))
        assert not found  # the cursor is after the message; now check the full ring
        assert any(event.entity == topic for event in watcher.ring.since(0))
    finally:
        await watcher.close()


async def test_redis_outage_reconnects_and_marks_the_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_WATCHER_PROBE_S", "1")
    container = _container("redis")
    watcher = RedisWatcher("redis_main", "redis://localhost:6379/0")
    key = f"qa:recovery:{uuid.uuid4().hex[:8]}"
    try:
        cursor = await watcher.arm([key])
        since = time.time()
        _docker("pause", container)
        try:
            assert await _until(lambda: watcher.health.state == "reconnecting", 30)
        finally:
            _docker("unpause", container)
        assert await _until(lambda: watcher.health.state == "running", 60)
        step = Step(
            name="s",
            call="POST /x",
            expect=Expect.model_validate({"redis": [{"key": key, "op": "set"}]}),
        )
        result = await _collect(watcher, cursor, step, since)
        # Keyspace events during the outage are gone: unverifiable, not "not set".
        assert [f.kind for f in result.failures] == ["infra"], result.failures
        client = Redis.from_url("redis://localhost:6379/0")
        try:
            fresh = await watcher.arm([key])
            await client.set(key, "1")
            assert await _until(lambda: any(e.entity == key for e in watcher.ring.since(0)), 10), (
                "watcher did not see events after reconnecting"
            )
            assert fresh is not None
        finally:
            await client.delete(key)
            await client.aclose()
    finally:
        await watcher.close()
