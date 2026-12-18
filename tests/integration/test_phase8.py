"""Phase 8 checks against the local test bed."""

import asyncio
import os
import subprocess
import time
from pathlib import Path

import httpx
import psycopg
import pytest

from qa_mcp.approvals import preapprove
from qa_mcp.ext.fuzz import run_schemathesis
from qa_mcp.ext.inject import inject_failure
from qa_mcp.ext.security import run_security_checks
from tests.integration.test_bug_matrix import BUGS, _wait_for_payment_group
from tests.integration.test_phase2 import _seed, _wait_for_order

ROOT = Path(__file__).resolve().parents[2]
ENV = "local"
PAYMENT = "testbed-payment-svc-1"
pytestmark = pytest.mark.integration


def _compose(services: list[str], **active: str) -> None:
    env = os.environ.copy()
    for name in BUGS:
        env[name] = active.get(name, "0")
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
            *services,
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )


def _payment_rows(order_id: int) -> int:
    with psycopg.connect(
        "postgresql://qa:qa-pg-Local-7731@localhost:5432/shop", connect_timeout=5
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM payments WHERE order_id = %s", (order_id,))
            row = cur.fetchone()
    return int(row[0]) if row else 0


@pytest.fixture(scope="module", autouse=True)
def _order_bugs() -> object:
    _compose(
        ["order-svc"],
        BUG_500_ON_NEGATIVE_QTY="1",
        BUG_IDOR="1",
    )
    _wait_for_order()
    yield
    _compose(["order-svc"])
    _wait_for_order()


async def _buy() -> int:
    _seed([42], available=1000)
    async with httpx.AsyncClient(timeout=10) as http:
        login = await http.post("http://127.0.0.1:8001/auth/login")
        token = login.json()["access_token"]
        created = await http.post(
            "http://127.0.0.1:8001/orders",
            json={"event_id": 42, "qty": 1},
            headers={"Authorization": f"Bearer {token}"},
        )
    assert created.status_code == 201, created.text
    return int(created.json()["id"])


async def test_schemathesis_finds_negative_qty_500() -> None:
    from qa_mcp.spec.openapi import load_openapi

    _seed([42], available=5000)
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    result = await run_schemathesis("order-svc", ENV, max_examples=15, checks="all", path="/orders")
    blob = " ".join(item["detail"] + item.get("curl", "") for item in result["failures"])
    assert result["ok"] is False
    assert "500" in blob


async def test_security_check_finds_idor() -> None:
    _seed([42], available=100)
    result = await run_security_checks("order-svc", ENV)
    checks = {item["check"] for item in result["failures"]}
    assert "idor" in checks
    assert "missing_auth" not in checks
    assert "mass_assignment" not in checks
    assert "verbose_error" not in checks


async def test_stopped_payment_recovers() -> None:
    preapprove("inject_failure", f"{ENV}:{PAYMENT}:stop:4s")
    held = asyncio.create_task(inject_failure(ENV, PAYMENT, "stop", "4s"))
    await asyncio.sleep(1)
    order_id = await _buy()
    await held
    deadline = time.time() + 15
    while time.time() < deadline:
        if _payment_rows(order_id):
            return
        await asyncio.sleep(0.25)
    raise AssertionError(f"payment row for {order_id} was not written after restart")


async def test_dlq_bug_does_not_recover() -> None:
    await asyncio.to_thread(_compose, ["payment-svc"], BUG_DLQ="1")
    try:
        await _wait_for_payment_group()
        preapprove("inject_failure", f"{ENV}:{PAYMENT}:stop:3s")
        held = asyncio.create_task(inject_failure(ENV, PAYMENT, "stop", "3s"))
        await asyncio.sleep(1)
        order_id = await _buy()
        await held
        await asyncio.sleep(5)
        assert _payment_rows(order_id) == 0
    finally:
        await asyncio.to_thread(_compose, ["payment-svc"])
        await _wait_for_payment_group()


async def test_network_delay_needs_tc() -> None:
    preapprove("inject_failure", f"{ENV}:{PAYMENT}:network_delay:1s")
    with pytest.raises(RuntimeError, match="tc"):
        await inject_failure(ENV, PAYMENT, "network_delay", "1s")
