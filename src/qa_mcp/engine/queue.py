"""Job queue. The default is Redis Streams; QA_MCP_QUEUE=memory keeps the in-process queue."""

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


def queue_for(run_id: str) -> JobQueue:
    """Redis Streams unless QA_MCP_QUEUE=memory."""
    import os

    if os.environ.get("QA_MCP_QUEUE", "redis") == "memory":
        return InProcessQueue()
    from qa_mcp.engine.redis_queue import RedisQueue

    return RedisQueue(
        consumer=f"engine-{run_id[:8]}",
        block_ms=200,
        stream_name=os.environ.get("QA_MCP_JOB_STREAM"),
    )
