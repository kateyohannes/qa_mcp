"""Job queue. In-process now; Redis or NATS can implement the same methods later."""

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

    async def get(self) -> Job: ...

    async def ack(self, job: Job) -> None: ...


class InProcessQueue:
    def __init__(self) -> None:
        self._queue: asyncio.Queue[Job] = asyncio.Queue()

    async def put(self, job: Job) -> None:
        await self._queue.put(job)

    async def get(self) -> Job:
        return await self._queue.get()

    async def ack(self, job: Job) -> None:
        del job
        self._queue.task_done()

    async def join(self) -> None:
        await self._queue.join()
