"""Production readiness P1: logging, readiness, shutdown and recovery."""

import asyncio
import io
import json
import logging
import os
from pathlib import Path
from typing import Any

import pytest

from qa_mcp.engine import runs
from qa_mcp.engine.queue import Job
from qa_mcp.engine.worker import serve
from qa_mcp.secrets.logging import bind, configure_logging
from qa_mcp.store.db import Store


@pytest.fixture
def restore_logging() -> Any:
    yield
    configure_logging()


def test_json_logs_carry_context_and_scrub_stdlib_records(
    monkeypatch: pytest.MonkeyPatch, restore_logging: None
) -> None:
    import structlog

    from qa_mcp.secrets.redact import REDACTOR

    REDACTOR.register("hunter2-secret-value")
    monkeypatch.setenv("QA_MCP_LOG_FORMAT", "json")
    stream = io.StringIO()
    configure_logging(stream)
    with bind(run_id="r1", scenario="buy"):
        structlog.get_logger("qa_mcp.test").info("hello", token="hunter2-secret-value")
    logging.getLogger("qa_mcp.watchers").warning("password=%s", "hunter2-secret-value")
    lines = [json.loads(line) for line in stream.getvalue().splitlines() if line.strip()]
    assert lines[0]["event"] == "hello" and lines[0]["run_id"] == "r1"
    assert lines[0]["level"] == "info" and "timestamp" in lines[0]
    assert "hunter2-secret-value" not in stream.getvalue()
    assert lines[1]["logger"] == "qa_mcp.watchers"


def test_log_level_filters(monkeypatch: pytest.MonkeyPatch, restore_logging: None) -> None:
    import structlog

    monkeypatch.setenv("QA_MCP_LOG_LEVEL", "warning")
    stream = io.StringIO()
    configure_logging(stream)
    structlog.get_logger().info("quiet")
    structlog.get_logger().warning("loud")
    assert "quiet" not in stream.getvalue() and "loud" in stream.getvalue()


def test_owner_detection() -> None:
    assert runs.owner_gone(runs.OWNER) is False
    host = runs.socket.gethostname()
    assert runs.owner_gone(f"{host}:{os.getpid()}:oldboot") is True  # earlier start, same pid
    assert runs.owner_gone("other-host:1:x") is False  # never judged
    assert runs.owner_gone(None) is False
    assert runs.owner_gone(f"{host}:99999999:x") is True


async def test_orphaned_runs_are_aborted_not_left_running(tmp_path: Path) -> None:
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    await store.init()
    host = runs.socket.gethostname()
    common = {"suite": "s", "env": "e", "total": 1, "triggered_by": "t", "git_sha": None}
    await store.create_run("dead", owner=f"{host}:99999999:x", **common)
    await store.create_run("alive", owner=runs.OWNER, **common)
    await store.create_run("legacy", **common)  # created before owners existed
    assert await runs.abort_runs(store, "owner stopped") == ["dead"]
    dead = await store.get_run("dead")
    assert dead["status"] == "error" and dead["totals"]["error"].startswith("aborted:")
    assert (await store.get_run("alive"))["status"] == "queued"
    assert (await store.get_run("legacy"))["status"] == "queued"
    assert await runs.abort_runs(store, "server stopped", only_owner=runs.OWNER) == ["alive"]
    await store.engine.dispose()


class _Queue:
    def __init__(self, jobs: list[Job]) -> None:
        self.jobs = jobs
        self.acked: list[int] = []
        self._put = len(jobs)
        self._acked = 0

    async def ensure_group(self) -> None:
        return None

    async def get(self) -> Job:
        if not self.jobs:
            await asyncio.sleep(0.01)
            raise TimeoutError
        return self.jobs.pop(0)

    async def ack(self, job: Job) -> None:
        self.acked.append(job.index)
        self._acked += 1


async def test_worker_survives_a_failing_job_and_acks_it() -> None:
    queue = _Queue([Job(run_id="r", scenario_path="a", index=i) for i in range(3)])

    async def handler(job: Job) -> None:
        if job.index == 1:
            raise RuntimeError("boom")

    await asyncio.wait_for(serve(handler, concurrency=1, queue=queue), 5)  # type: ignore[arg-type]
    assert queue.acked == [0, 1, 2]


async def test_worker_does_not_ack_an_interrupted_job() -> None:
    queue = _Queue([Job(run_id="r", scenario_path="a", index=0)])
    started = asyncio.Event()

    async def handler(job: Job) -> None:
        started.set()
        await asyncio.sleep(30)

    task = asyncio.create_task(serve(handler, concurrency=1, queue=queue))  # type: ignore[arg-type]
    await asyncio.wait_for(started.wait(), 5)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert queue.acked == []  # stays pending in Redis; another worker reclaims it


async def test_readiness_reports_a_broken_store(monkeypatch: pytest.MonkeyPatch) -> None:
    from qa_mcp import readiness

    class _Broken:
        url = "postgresql+asyncpg://x"

        async def ping(self) -> None:
            raise ConnectionRefusedError("db down")

    class _Engine:
        store = _Broken()

    monkeypatch.setattr("qa_mcp.engine.runs.get_engine", lambda: _Engine())
    result = await readiness.readiness()
    assert result["ready"] is False
    assert result["checks"]["store"]["ok"] is False
    assert "db down" in result["checks"]["store"]["error"]
    assert result["checks"]["queue"] == {**result["checks"]["queue"], "ok": True, "mode": "memory"}


def test_oversized_payloads_keep_matchable_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime

    from qa_mcp.watchers.base import ChangeEvent
    from qa_mcp.watchers.ring import Ring

    monkeypatch.setenv("QA_MCP_MAX_EVENT_BYTES", "200")
    ring = Ring(maxlen=5)
    stored = ring.append(
        ChangeEvent(
            source="k",
            kind="kafka",
            entity="t",
            op="publish",
            ts=datetime.now(UTC),
            after={"order_id": 7, "blob": "x" * 5000, "items": list(range(500))},
        )
    )
    assert stored.after is not None
    assert stored.after["order_id"] == 7 and stored.after["_truncated"] is True
    assert "blob" not in stored.after and "items" not in stored.after
    small = ring.append(
        ChangeEvent(
            source="k", kind="kafka", entity="t", op="p", ts=datetime.now(UTC), after={"a": 1}
        )
    )
    assert small.after == {"a": 1}


def test_concurrent_run_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = runs.Engine.__new__(runs.Engine)

    class _Busy:
        def done(self) -> bool:
            return False

    engine._drives = {"a": _Busy(), "b": _Busy()}  # type: ignore[dict-item]
    monkeypatch.setenv("QA_MCP_MAX_CONCURRENT_RUNS", "2")
    with pytest.raises(RuntimeError, match="limit is 2"):
        engine._admit()
    monkeypatch.setenv("QA_MCP_MAX_CONCURRENT_RUNS", "0")
    engine._admit()
