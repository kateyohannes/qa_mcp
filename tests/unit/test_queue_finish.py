"""One Redis stream, and a run is finalized by the first caller only."""

import asyncio

from qa_mcp.engine.queue import queue_for
from qa_mcp.engine.redis_queue import STREAM
from qa_mcp.store.db import Store


def test_redis_queue_is_the_shared_stream(monkeypatch) -> None:
    monkeypatch.setenv("QA_MCP_QUEUE", "redis")
    created: dict[str, object] = {}

    class FakeQueue:
        def __init__(self, **kwargs: object) -> None:
            created.update(kwargs)

    monkeypatch.setattr("qa_mcp.engine.redis_queue.RedisQueue", FakeQueue)
    queue_for("abc123")
    assert created.get("stream", STREAM) == "qa:jobs"


async def test_claim_finish_lets_one_caller_through(tmp_path) -> None:
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    await store.init()
    run_id = "a" * 32
    await store.create_run(
        run_id, suite="suite", env="local", total=2, triggered_by="test", git_sha=None
    )
    await store.set_status(run_id, "running")
    first, second = await asyncio.gather(
        store.claim_finish(run_id, "passed"),
        store.claim_finish(run_id, "passed"),
    )
    assert {first, second} == {True, False}
    assert (await store.get_run(run_id))["status"] == "passed"
