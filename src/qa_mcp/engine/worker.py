"""Worker process. Pulls Redis jobs and runs scenarios outside the MCP server."""

import argparse
import asyncio
import contextlib
import os
import signal
from collections.abc import Awaitable, Callable

import structlog

from qa_mcp.engine.queue import Job
from qa_mcp.engine.redis_queue import RedisQueue
from qa_mcp.runner.step import shared_client

Handler = Callable[[Job], Awaitable[None]]
log = structlog.get_logger("qa_mcp.worker")


def shutdown_grace_s() -> float:
    """How long a stopping worker lets in-flight scenarios finish (QA_MCP_SHUTDOWN_GRACE_S)."""
    try:
        return max(0.0, float(os.environ.get("QA_MCP_SHUTDOWN_GRACE_S", "60")))
    except ValueError:
        return 60.0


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
            # A job interrupted by shutdown is NOT acked: Redis keeps it pending and another
            # worker reclaims it (XAUTOCLAIM). Before, `finally: ack` lost it. A handler error
            # is logged and acked, and the loop keeps serving (it used to end the worker).
            try:
                await handler(job)
            except asyncio.CancelledError:
                log.warning("job_interrupted", run_id=job.run_id, index=job.index)
                raise
            except Exception as exc:
                log.error("job_failed", run_id=job.run_id, index=job.index, error=str(exc)[:500])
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
    except ImportError:
        log.debug("uvloop_unavailable")
    asyncio.run(_run(args.concurrency))


async def _run(concurrency: int) -> None:
    from qa_mcp.engine.runs import get_engine

    engine = get_engine()

    async def handle(job: Job) -> None:
        scenario_id = f"{job.run_id}:{job.index}"
        if await engine.store.has_scenario(scenario_id):
            return
        await engine.run_queued(job)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, stop.set)
    log.info("worker_started", concurrency=concurrency, pid=os.getpid())
    serving = asyncio.create_task(serve(handle, concurrency=concurrency, stop=stop))
    stopping = asyncio.create_task(stop.wait())
    await asyncio.wait({serving, stopping}, return_when=asyncio.FIRST_COMPLETED)
    stopping.cancel()
    if not serving.done():
        grace = shutdown_grace_s()
        log.info("worker_draining", grace_s=grace)
        try:
            await asyncio.wait_for(asyncio.shield(serving), grace)
        except TimeoutError:
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)
    elif serving.exception() is not None:
        log.error("worker_stopped", error=str(serving.exception())[:500])
    from qa_mcp.watchers.hub import close_hub

    await close_hub()
    log.info("worker_stopped")


__all__ = ["serve", "main", "Handler"]


if __name__ == "__main__":
    main()
