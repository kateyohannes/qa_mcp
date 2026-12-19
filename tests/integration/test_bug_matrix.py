"""Each bug switch fails only the expectation that switch is supposed to break."""

import asyncio
import os
import subprocess
import time
from pathlib import Path

import psycopg
import pytest
from aiokafka.admin import AIOKafkaAdminClient

from qa_mcp.server import run_scenario
from qa_mcp.watchers.hub import close_hub
from qa_mcp.watchers.postgres import LogicalPostgresWatcher

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration

BUGS = [
    "BUG_WRONG_SCHEMA",
    "BUG_NO_REDIS_DECR",
    "BUG_ERROR_LOG",
    "BUG_SLOW_MS",
    "BUG_PAYMENT_NO_CONSUME",
    "BUG_DLQ",
    "BUG_500_ON_NEGATIVE_QTY",
    "BUG_IDOR",
    "BUG_NO_MYSQL_INSERT",
    "BUG_NO_RABBIT_ACK",
]

CASES = [
    (None, set()),
    ("BUG_NO_REDIS_DECR", {"redis event:42:available decr"}),
    (
        "BUG_PAYMENT_NO_CONSUME",
        {"kafka order.created consumed_by payment-svc", "pg_main payments INSERT"},
    ),
    ("BUG_DLQ", {"kafka order.created dlq", "pg_main payments INSERT"}),
    ("BUG_ERROR_LOG", {"logs order-svc no_match ERROR|panic"}),
]


def _recreate_services(active: str | None) -> None:
    env = os.environ.copy()
    for name in BUGS:
        env[name] = "1" if name == active else "0"
    subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            "testbed/docker-compose.yml",
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            "order-svc",
            "payment-svc",
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )
    deadline = time.time() + 30
    pending = {"http://127.0.0.1:8001/health", "http://127.0.0.1:8002/health"}
    import urllib.request

    while pending and time.time() < deadline:
        for url in list(pending):
            try:
                with urllib.request.urlopen(url, timeout=1) as response:
                    if response.status == 200:
                        pending.discard(url)
            except OSError:
                time.sleep(0.3)
    if pending:
        raise AssertionError(f"services not healthy: {pending}")


async def _recreate(active: str | None) -> None:
    await asyncio.to_thread(_recreate_services, active)
    if active != "BUG_PAYMENT_NO_CONSUME":
        await _wait_for_payment_group()


def _group_state(described: list[object]) -> tuple[str, list[object]]:
    response = described[0]
    groups = getattr(response, "groups", None)
    if not groups:
        return "", []
    group = groups[0]
    return str(group[2]), list(group[5])


async def _wait_for_payment_group() -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers="localhost:19092")
    await admin.start()
    try:
        for _ in range(60):
            described = await admin.describe_consumer_groups(["payment-svc"])
            state, members = _group_state(described)
            if state == "Stable" and len(members) == 1:
                return
            await asyncio.sleep(0.25)
    finally:
        await admin.close()
    raise AssertionError("payment-svc consumer group did not become stable")


@pytest.fixture(autouse=True)
async def _reset_bugs() -> object:
    from tests.integration.test_phase2 import _seed

    _seed([42])
    yield
    from qa_mcp.watchers.hub import close_hub

    await close_hub()
    await _recreate(None)


@pytest.mark.parametrize(("bug", "expected"), CASES)
async def test_bug_matrix(bug: str | None, expected: set[str]) -> None:
    await _recreate(bug)
    result = await run_scenario("local", "examples/scenarios/ticket_purchase.yaml")
    buy = next(step for step in result["steps"] if step["name"] == "buy")
    failed = {item["expectation"] for item in buy["effects"] if not item["met"]}
    assert failed == expected, buy
    if bug is None:
        assert result["ok"] is True


@pytest.mark.parametrize(
    ("bug", "expected"),
    [
        (None, set()),
        ("BUG_NO_MYSQL_INSERT", {"mysql_main payments INSERT"}),
        ("BUG_NO_RABBIT_ACK", {"rabbit payments ack"}),
    ],
)
async def test_payment_effect_bugs(bug: str | None, expected: set[str]) -> None:
    await _recreate(bug)
    result = await run_scenario("local", "examples/scenarios/payment_effects.yaml")
    buy = next(step for step in result["steps"] if step["name"] == "buy")
    failed = {item["expectation"] for item in buy["effects"] if not item["met"]}
    assert failed == expected, buy
    if bug is None:
        assert result["ok"] is True


async def test_same_event_matches_only_its_own_row() -> None:
    import asyncio

    from qa_mcp.config.load import load_environment, load_scenario
    from qa_mcp.runner.scenario import execute_scenario
    from qa_mcp.secrets.resolver import SecretResolver
    from qa_mcp.spec.openapi import load_openapi

    await _recreate(None)
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    load_openapi("payment-svc", "http://127.0.0.1:8002/openapi.json")
    environment = load_environment("local")
    scenario = load_scenario("examples/scenarios/ticket_purchase.yaml")
    results = await asyncio.gather(
        *[execute_scenario(scenario, environment, SecretResolver()) for _ in range(4)]
    )
    seen: set[str] = set()
    for result in results:
        assert result.ok, [
            (step.name, step.status, [failure.detail for failure in step.failures])
            for step in result.steps
        ]
        buy = next(step for step in result.steps if step.name == "buy")
        orders = next(item for item in buy.effects if item.expectation == "pg_main orders INSERT")
        assert len(orders.matched) == 1
        assert orders.matched[0] not in seen
        seen.add(orders.matched[0])


async def test_slot_released_and_no_leftover_consumer_group() -> None:
    from qa_mcp.watchers.kafka import KafkaWatcher

    url = "postgresql://qa:qa-pg-Local-7731@localhost:5432/shop"
    logical = LogicalPostgresWatcher(url, slot="qa_mcp_integration")
    await logical.start()
    kafka = KafkaWatcher("kafka_main", "localhost:19092")
    await kafka.arm(["order.created"])
    group = kafka.group_id
    await logical.close()
    await kafka.close()
    await close_hub()
    with psycopg.connect(url, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT slot_name, active FROM pg_replication_slots "
                "WHERE slot_name='qa_mcp_integration'"
            )
            slots = cur.fetchall()
    assert slots == [("qa_mcp_integration", False)]
    if not group:
        return
    admin = AIOKafkaAdminClient(bootstrap_servers="localhost:19092")
    await admin.start()
    try:
        described = await admin.describe_consumer_groups([group])
    finally:
        await admin.close()
    _state, members = _group_state(described)
    assert not members
