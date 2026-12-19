"""Phase 9 on the test bed: `journey: auto` follows order-svc → order.created → payment-svc and
notification-svc → their rows → their events, hop by hop. Each notification-svc bug switch must
fail exactly its hop; descendants are skipped and the payment-svc branch still passes.

    docker compose -f testbed/docker-compose.yml up -d --build && ./testbed/seed.sh
    uv run pytest -m integration tests/integration/test_journey.py
"""

import asyncio
import os
import subprocess
import time
import urllib.request
from pathlib import Path

import pytest
from aiokafka.admin import AIOKafkaAdminClient

from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import load_openapi
from qa_mcp.watchers.hub import close_hub

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration
NOTIF_BUGS = [
    "BUG_NOTIF_NO_CONSUME",
    "BUG_NOTIF_WRONG_DATA",
    "BUG_NOTIF_NO_PUBLISH",
    "BUG_NOTIF_SLOW_MS",
]

H6 = "notification-svc consumes order.created"
H7 = "notification-svc writes pg_main.notifications INSERT"
H8 = "notification-svc publishes notification.sent"
PAYMENT = {
    "payment-svc consumes order.created",
    "payment-svc writes pg_main.payments INSERT",
    "payment-svc publishes payment.completed",
}


def _recreate(bug: str | None, value: str = "1") -> None:
    env = os.environ.copy()
    for name in NOTIF_BUGS:
        env[name] = "0"
    if bug is not None:
        env[bug] = value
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
            "notification-svc",
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )
    deadline = time.time() + 40
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8003/health", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.3)
    raise AssertionError("notification-svc not healthy")


async def _wait_stable(group: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers="localhost:19092")
    await admin.start()
    try:
        for _ in range(80):
            described = await admin.describe_consumer_groups([group])
            groups = getattr(described[0], "groups", None)
            if groups and str(groups[0][2]) == "Stable" and len(list(groups[0][5])) == 1:
                return
            await asyncio.sleep(0.25)
    finally:
        await admin.close()
    raise AssertionError(f"{group} did not become stable")


async def _run() -> dict[str, dict[str, object]]:
    from tests.integration.test_phase2 import _seed

    _seed([42])
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    try:
        result = await execute_scenario(
            load_scenario("order_journey"), load_environment("local"), SecretResolver()
        )
    finally:
        await close_hub()
    step = next(item for item in result.steps if item.name == "place_order")
    assert step.journey, [(f.kind, f.detail) for f in step.failures]
    return {str(hop["label"]): hop for hop in step.journey}


@pytest.fixture(autouse=True)
async def _healthy_after() -> object:
    yield
    await asyncio.to_thread(_recreate, None)


async def test_healthy_journey_passes_every_hop() -> None:
    await asyncio.to_thread(_recreate, None)
    await _wait_stable("notification-svc")
    hops = await _run()
    assert len(hops) == 8
    assert {label: hop["status"] for label, hop in hops.items()} == dict.fromkeys(hops, "passed")
    assert all(hop["hop_latency_ms"] is not None for hop in hops.values())


@pytest.mark.parametrize(
    ("bug", "value", "failed", "skipped"),
    [
        ("BUG_NOTIF_NO_CONSUME", "1", {H6: "timeout"}, {H7, H8}),
        ("BUG_NOTIF_WRONG_DATA", "1", {H7: "failed"}, set()),
        ("BUG_NOTIF_NO_PUBLISH", "1", {H8: "timeout"}, set()),
        ("BUG_NOTIF_SLOW_MS", "20000", {H6: "timeout"}, {H7, H8}),
    ],
)
async def test_each_bug_fails_exactly_its_hop(
    bug: str, value: str, failed: dict[str, str], skipped: set[str]
) -> None:
    await asyncio.to_thread(_recreate, bug, value)
    if bug != "BUG_NOTIF_NO_CONSUME":
        await _wait_stable("notification-svc")
    hops = await _run()
    bad = {
        label: str(hop["status"])
        for label, hop in hops.items()
        if hop["status"] in {"failed", "timeout"}
    }
    assert bad == failed, hops
    assert {label for label, hop in hops.items() if hop["status"] == "skipped"} == skipped
    for label in PAYMENT:
        assert hops[label]["status"] == "passed", hops[label]
    if bug == "BUG_NOTIF_WRONG_DATA":
        assert "check event_id" in str(hops[H7]["detail"])


async def test_concurrent_journeys_never_cross_match() -> None:
    from tests.integration.test_phase2 import _seed

    await asyncio.to_thread(_recreate, None)
    await _wait_stable("notification-svc")
    _seed([42], available=1000)
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    environment = load_environment("local")
    scenario = load_scenario("order_journey")
    try:
        results = await asyncio.gather(
            *[execute_scenario(scenario, environment, SecretResolver()) for _ in range(20)]
        )
    finally:
        await close_hub()
    seen: set[str] = set()
    for result in results:
        step = next(item for item in result.steps if item.name == "place_order")
        assert result.ok, [hop for hop in step.journey if hop["status"] != "passed"]
        for hop in step.journey:
            for matched in hop.get("matched") or []:
                key = f"{hop['label']}|{matched}"
                assert key not in seen, key
                seen.add(key)
