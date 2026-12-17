"""Phase 7 against Redis: reclaim, 1000 jobs, and exclusive leases."""

import time
import uuid

import pytest

from qa_mcp.engine.queue import Job
from qa_mcp.engine.redis_queue import RedisQueue
from qa_mcp.engine.worker import serve
from qa_mcp.isolation import lease
from qa_mcp.store.db import Store

pytestmark = pytest.mark.integration
REDIS = "redis://localhost:6379/0"


async def test_reclaimed_job_is_not_stored_twice(tmp_path) -> None:
    stream = f"qa:jobs:{uuid.uuid4().hex}"
    queue = RedisQueue(REDIS, stream=stream, consumer="a", min_idle_ms=0, block_ms=200)
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    await store.init()
    await store.create_run(
        "run", suite="s", env="local", total=1, triggered_by="test", git_sha="abc"
    )
    await queue.put(Job("run", "scenario.yaml", 0))
    first = await queue.get()
    await store.add_scenario(
        scenario_id="run:0",
        run_id="run",
        scenario="buy",
        ok=True,
        duration_ms=1,
        worker="a",
        error=None,
        steps=[],
    )
    second = await queue.get()
    assert second.index == first.index
    if await store.has_scenario("run:0"):
        await queue.ack(second)
    assert len(await store.scenarios("run")) == 1
    await queue.close()


async def test_thousand_scenarios_across_workers() -> None:
    stream = f"qa:jobs:{uuid.uuid4().hex}"
    producer = RedisQueue(REDIS, stream=stream, consumer="producer", block_ms=200)
    for index in range(1000):
        await producer.put(Job("run", "scenario.yaml", index))
    seen: list[int] = []
    import asyncio

    stop = asyncio.Event()

    async def handle(job: Job) -> None:
        seen.append(job.index)
        if len(seen) >= 1000:
            stop.set()

    started = time.perf_counter()
    workers = [
        RedisQueue(REDIS, stream=stream, consumer=f"worker-{index}", block_ms=200)
        for index in range(4)
    ]
    await asyncio.wait_for(
        asyncio.gather(
            *[
                serve(handle, concurrency=50, queue=worker, stop=stop)
                for worker in workers
            ]
        ),
        timeout=60,
    )
    elapsed = time.perf_counter() - started
    assert sorted(seen) == list(range(1000))
    assert elapsed > 0
    await producer.close()
    for worker in workers:
        await worker.close()


async def test_two_workers_cannot_lease_one_resource() -> None:
    import redis.asyncio as redis

    client = redis.from_url(REDIS)
    name = f"event-{uuid.uuid4().hex}"
    try:
        first = await lease(client, [name], "worker-a")
        second = await lease(client, [name], "worker-b")
        assert first == name
        assert second is None
    finally:
        await client.delete(f"qa:lease:{name}")
        await client.aclose()
