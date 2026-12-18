"""Job queue. QA_MCP_QUEUE=auto (default) uses Redis Streams when reachable, else in-process."""

import asyncio
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Job:
    run_id: str
    scenario_path: str
    index: int
    attempt: int = 1
    delivery_id: str = ""


class JobQueue(Protocol):
    async def put(self, job: Job) -> None: ...

    async def get(self, consumer: str | None = None) -> Job: ...

    async def ack(self, job: Job) -> None: ...

    async def join(self) -> None: ...

    async def close(self) -> None: ...


class InProcessQueue:
    def __init__(self) -> None:
        self._queue: asyncio.Queue[Job] = asyncio.Queue()

    async def put(self, job: Job) -> None:
        await self._queue.put(job)

    async def get(self, consumer: str | None = None) -> Job:
        del consumer
        return await self._queue.get()

    async def ack(self, job: Job) -> None:
        del job
        self._queue.task_done()

    async def join(self) -> None:
        await self._queue.join()

    async def close(self) -> None:
        return None


_PROBE_TTL_S = 30.0
_probes: dict[str, tuple[bool, float]] = {}


def queue_mode() -> str:
    """`redis` or `memory`.

    QA_MCP_QUEUE=redis|memory forces a mode. The default `auto` uses Redis when it answers a
    ping (re-checked every 30s) and falls back to the in-process queue otherwise. External
    workers (QA_MCP_EXECUTION=external) always need Redis.
    """
    import os
    import time

    mode = os.environ.get("QA_MCP_QUEUE", "auto").strip().lower()
    if mode in {"redis", "memory"}:
        return mode
    if os.environ.get("QA_MCP_EXECUTION", "embedded") == "external":
        return "redis"
    url = os.environ.get("QA_MCP_REDIS", "redis://localhost:6379/0")
    cached = _probes.get(url)
    now = time.monotonic()
    if cached is None or now - cached[1] > _PROBE_TTL_S:
        cached = (_redis_answers(url), now)
        _probes[url] = cached
    return "redis" if cached[0] else "memory"


def _redis_answers(url: str) -> bool:
    import redis

    client = redis.Redis.from_url(url, socket_connect_timeout=0.3, socket_timeout=0.3)
    try:
        return bool(client.ping())
    except Exception:
        return False
    finally:
        client.close()


def queue_for(run_id: str) -> JobQueue:
    """Redis Streams or the in-process queue, per queue_mode()."""
    import os

    if queue_mode() == "memory":
        return InProcessQueue()
    from qa_mcp.engine.redis_queue import RedisQueue

    return RedisQueue(
        consumer=f"engine-{run_id[:8]}",
        block_ms=200,
        stream_name=os.environ.get("QA_MCP_JOB_STREAM"),
    )
