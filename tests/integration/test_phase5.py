"""Phase 5 against the test bed: baseline, slow-buy regression, bottleneck, guard."""

import asyncio
import os
import subprocess
from pathlib import Path

import pytest

from qa_mcp.engine.runs import Engine
from qa_mcp.perf.runner import _group_lag, read_perf
from qa_mcp.server import run_load_test
from qa_mcp.store.db import Store
from tests.integration.test_bug_matrix import BUGS
from tests.integration.test_phase2 import _seed, _wait_for_order

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration


def _recreate_order(slow_ms: int) -> None:
    env = os.environ.copy()
    for name in BUGS:
        env[name] = "0"
    env["BUG_SLOW_MS"] = str(slow_ms)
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
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )
    _wait_for_order()


async def _run(engine: Engine) -> str:
    started = await engine.start_load("purchase_smoke", "perf", "test")
    await engine.wait(started["run_id"])
    return str(started["run_id"])


async def test_guard_refuses_local() -> None:
    refused = await run_load_test("purchase_smoke", "local")
    assert refused["ok"] is False
    assert "does not allow load tests" in str(refused["error"])


async def test_slow_buy_regresses_against_the_baseline(tmp_path: Path) -> None:
    _seed(list(range(1000, 1021)), available=1000)
    await asyncio.to_thread(_recreate_order, 0)
    engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"))
    healthy = await _run(engine)
    assert (await engine.status(healthy))["status"] == "passed"
    from qa_mcp.approvals import preapprove

    preapprove("set_baseline", healthy)
    await engine.set_baseline(healthy)
    await asyncio.to_thread(_recreate_order, 500)
    try:
        slow = await _run(engine)
        summary = read_perf(slow)
        flagged = {step["step"] for step in summary["steps"] if step.get("flagged")}
        assert flagged == {"buy"}
        assert "p95_ms" in summary["steps"][0]
        assert "consumer_lag" in summary
    finally:
        await asyncio.to_thread(_recreate_order, 0)


def _docker(args: list[str]) -> None:
    subprocess.run(args, cwd=ROOT, check=True)


async def test_constrained_payment_is_the_bottleneck(tmp_path: Path) -> None:
    container = "testbed-payment-svc-1"
    await asyncio.to_thread(_docker, ["docker", "update", "--cpus", "0.2", container])
    await asyncio.to_thread(
        _docker, ["docker", "exec", "-d", container, "python", "-c", "while True: pass"]
    )
    try:
        engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"))
        run_id = await _run(engine)
        summary = read_perf(run_id)
        bottleneck = summary.get("bottleneck") or {}
        assert bottleneck.get("container") == "payment-svc"
    finally:
        await asyncio.to_thread(_release_payment, container)
        await _drain_payment()


def _release_payment(container: str) -> None:
    """Drop the CPU cap and the burn loop without restarting the consumer."""
    top = subprocess.run(
        ["docker", "top", container, "-eo", "pid,args"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    for line in top.stdout.splitlines()[1:]:
        if "while True" not in line:
            continue
        pid = line.split(maxsplit=1)[0]
        subprocess.run(["kill", pid], check=False)
    # Docker refuses more CPUs than the machine has (GitHub runners have 4).
    cpus = subprocess.run(
        ["docker", "info", "--format", "{{.NCPU}}"], check=True, capture_output=True, text=True
    ).stdout.strip()
    subprocess.run(["docker", "update", "--cpus", cpus, container], cwd=ROOT, check=True)


async def _drain_payment() -> None:
    for _ in range(40):
        try:
            lag = await _group_lag("localhost:19092", "payment-svc", "order.created")
        except Exception:
            lag = None
        if lag is not None and lag < 5:
            return
        await asyncio.sleep(0.25)
