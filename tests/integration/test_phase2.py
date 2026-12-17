"""Phase 2 checks against the local test bed."""

import asyncio
import time
from pathlib import Path

import pytest

from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.engine.runs import Engine
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import load_openapi
from qa_mcp.store.db import Store

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.integration


def _wait_for_order() -> None:
    import urllib.request

    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:8001/health", timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.3)
    raise AssertionError("order-svc did not become healthy")


def _seed(ids: list[int], available: int = 100) -> None:
    import psycopg
    import redis

    with psycopg.connect(
        "postgresql://qa:qa-pg-Local-7731@localhost:5432/shop", connect_timeout=5
    ) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO seats (event_id, available) VALUES (%s, %s) "
                "ON CONFLICT (event_id) DO UPDATE SET available = %s",
                [(event_id, available, available) for event_id in ids],
            )
        conn.commit()
    client = redis.Redis.from_url("redis://localhost:6379/0")
    pipe = client.pipeline()
    for event_id in ids:
        pipe.set(f"event:{event_id}:available", available)
    pipe.execute()
    client.close()


def _copies(directory: Path, count: int) -> None:
    source = (ROOT / "examples/scenarios/ticket_purchase.yaml").read_text(encoding="utf-8")
    scenarios = directory / "scenarios"
    scenarios.mkdir()
    for index in range(count):
        text = source.replace("event_id: 42", f"event_id: {1000 + index}")
        text = text.replace("scenario: ticket_purchase", f"scenario: ticket_{index}")
        (scenarios / f"ticket_{index}.yaml").write_text(text, encoding="utf-8")
    (directory / "suite.yaml").write_text(
        "suite: hundred\ninclude:\n  paths: ['scenarios/*.yaml']\n"
        "concurrency: 20\ntimeout_per_scenario: 120s\n",
        encoding="utf-8",
    )


async def test_phase2_hundred(tmp_path: Path) -> None:
    _wait_for_order()
    _copies(tmp_path, 100)
    _seed([1000 + index for index in range(100)])
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    engine = Engine(store)
    load_openapi("order-svc", "http://127.0.0.1:8001/openapi.json")
    load_openapi("payment-svc", "http://127.0.0.1:8002/openapi.json")
    environment = load_environment(str(ROOT / "examples/environments/local.yaml"))
    scenario = load_scenario(str(tmp_path / "scenarios/ticket_0.yaml"))
    started_one = time.perf_counter()
    one = await execute_scenario(scenario, environment, SecretResolver())
    one_elapsed = time.perf_counter() - started_one
    assert one.ok, one.model_dump(mode="json")

    started = await engine.start(
        str(tmp_path / "suite.yaml"),
        str(ROOT / "examples/environments/local.yaml"),
        "test",
    )
    saw_partial = False
    for _ in range(400):
        snapshot = await engine.status(started["run_id"])
        if 0 < snapshot["done"] < snapshot["total"]:
            saw_partial = True
            break
        if snapshot["status"] not in {"queued", "running"}:
            break
        await asyncio.sleep(0.02)
    await engine.wait(started["run_id"])
    snapshot = await engine.status(started["run_id"])
    if snapshot["status"] != "passed":
        errors = [row["error"] for row in await store.scenarios(started["run_id"]) if not row["ok"]]
        raise AssertionError(errors[:8])
    assert snapshot["passed"] == 100
    seen: set[str] = set()
    for row in await store.scenarios(started["run_id"]):
        for step in await store.steps_for(row["id"]):
            for effect in step.get("effects") or []:
                if effect.get("expectation") != "pg_main orders INSERT":
                    continue
                for matched in effect.get("matched") or []:
                    assert matched not in seen
                    seen.add(str(matched))
    assert len(seen) == 100
    assert saw_partial
    assert snapshot["elapsed_s"] < one_elapsed * 40


async def test_phase2_cancel(tmp_path: Path) -> None:
    _wait_for_order()
    _copies(tmp_path, 30)
    _seed([1000 + index for index in range(30)])
    engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"))
    started = await engine.start(
        str(tmp_path / "suite.yaml"),
        str(ROOT / "examples/environments/local.yaml"),
        "test",
    )
    await asyncio.sleep(0.2)
    await engine.cancel(started["run_id"])
    await asyncio.wait_for(engine.wait(started["run_id"]), timeout=30)
    snapshot = await engine.status(started["run_id"])
    assert snapshot["status"] == "cancelled"
    assert snapshot["done"] == 30
