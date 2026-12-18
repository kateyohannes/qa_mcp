"""Worker process. Pulls Redis jobs and runs scenarios outside the MCP server."""

import argparse
import asyncio
import os
from collections.abc import Awaitable, Callable

from qa_mcp.engine.queue import Job
from qa_mcp.engine.redis_queue import RedisQueue
from qa_mcp.runner.step import shared_client

Handler = Callable[[Job], Awaitable[None]]


async def serve(
    handler: Handler,
    *,
    concurrency: int = 50,
    queue: RedisQueue | None = None,
    consumer: str = "worker",
    stop: asyncio.Event | None = None,
) -> None:
    """Run `concurrency` loops. Redis commands are serialized; scenario work is not."""
    jobs = queue or RedisQueue(consumer=consumer)
    await jobs.ensure_group()
    lock = asyncio.Lock()
    shared_client(os.environ.get("QA_MCP_ENV", "local"))

    async def loop() -> None:
        while stop is None or not stop.is_set():
            async with lock:
                try:
                    job = await jobs.get()
                except TimeoutError:
                    if stop is not None and stop.is_set():
                        return
                    if jobs._put and jobs._acked >= jobs._put:
                        return
                    continue
            try:
                await handler(job)
            finally:
                async with lock:
                    await jobs.ack(job)

    await asyncio.gather(*[loop() for _ in range(max(1, concurrency))])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--concurrency", type=int, default=50)
    args = parser.parse_args()
    try:
        import uvloop

        uvloop.install()
    except Exception:
        pass
    asyncio.run(_run(args.concurrency))


async def _run(concurrency: int) -> None:
    from qa_mcp.engine.runs import get_engine

    engine = get_engine()

    async def handle(job: Job) -> None:
        scenario_id = f"{job.run_id}:{job.index}"
        if await engine.store.has_scenario(scenario_id):
            return
        await engine.run_queued(job)

    await serve(handle, concurrency=concurrency)


__all__ = ["serve", "main", "Handler"]


if __name__ == "__main__":
    main()
