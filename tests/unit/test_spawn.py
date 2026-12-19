"""#16: QA_MCP_EXECUTION=spawn starts local workers so runs leave the MCP process."""

import asyncio
import sys

import pytest

import qa_mcp.engine.spawn as spawn
from qa_mcp.engine.runs import _external_workers, _prepare_execution


class _FakeProc:
    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.returncode: int | None = None
        self.terminated = False

    def terminate(self) -> None:
        self.terminated = True
        self.returncode = -15

    def kill(self) -> None:
        self.returncode = -9

    async def wait(self) -> int:
        return self.returncode or 0


@pytest.fixture
def launched(monkeypatch: pytest.MonkeyPatch) -> list[tuple[object, ...]]:
    calls: list[tuple[object, ...]] = []

    async def fake_exec(*args: object, **kwargs: object) -> _FakeProc:
        calls.append(args)
        env = kwargs.get("env")
        assert isinstance(env, dict) and env["QA_MCP_EXECUTION"] == "external"
        return _FakeProc(1000 + len(calls))

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(spawn, "POOL", spawn.WorkerPool())
    return calls


async def test_pool_starts_missing_workers_only(launched: list[tuple[object, ...]]) -> None:
    pool = spawn.POOL
    assert await pool.ensure(2, 10) == [1001, 1002]
    assert launched[0][:5] == (sys.executable, "-m", "qa_mcp.engine.worker", "--concurrency", "10")
    assert await pool.ensure(2, 10) == []
    pool.procs[0].returncode = 1  # one worker died
    assert await pool.ensure(2, 10) == [1003]
    await pool.stop()
    assert pool.alive() == 0


async def test_spawn_uses_workers_when_redis_answers(
    monkeypatch: pytest.MonkeyPatch, launched: list[tuple[object, ...]]
) -> None:
    monkeypatch.setenv("QA_MCP_EXECUTION", "spawn")
    monkeypatch.setenv("QA_MCP_QUEUE", "redis")
    monkeypatch.setenv("QA_MCP_SPAWN_WORKERS", "3")
    warnings: list[str] = []
    assert await _prepare_execution(warnings) == "spawned workers (3)"
    assert _external_workers() is True and warnings == []
    await spawn.POOL.stop()


async def test_spawn_falls_back_without_redis(
    monkeypatch: pytest.MonkeyPatch, launched: list[tuple[object, ...]]
) -> None:
    monkeypatch.setenv("QA_MCP_EXECUTION", "spawn")
    monkeypatch.setenv("QA_MCP_QUEUE", "memory")
    warnings: list[str] = []
    assert await _prepare_execution(warnings) == "in-process"
    assert "needs Redis" in warnings[0] and launched == []
    assert _external_workers() is False


def test_worker_module_is_runnable() -> None:
    import subprocess

    done = subprocess.run(
        [sys.executable, "-m", "qa_mcp.engine.worker", "--help"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0 and "--concurrency" in done.stdout
