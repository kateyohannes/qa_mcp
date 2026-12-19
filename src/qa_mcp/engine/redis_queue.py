"""Redis Streams job queue. A dead worker's job is reclaimed, then acked once."""

import json
import os
from typing import Any

import redis.asyncio as redis

from qa_mcp.engine.queue import Job

STREAM = "qa:jobs"
GROUP = "qa-workers"


class RedisQueue:
    def __init__(
        self,
        url: str | None = None,
        *,
        stream: str = STREAM,
        group: str = GROUP,
        consumer: str = "worker",
        min_idle_ms: int | None = None,
        block_ms: int = 5000,
        stream_name: str | None = None,
    ) -> None:
        self.url = url or os.environ.get("QA_MCP_REDIS", "redis://localhost:6379/0")
        self.stream = stream_name or os.environ.get("QA_MCP_JOB_STREAM", stream)
        self.group = group
        self.consumer = consumer
        self.min_idle_ms = (
            min_idle_ms
            if min_idle_ms is not None
            else int(os.environ.get("QA_MCP_CLAIM_IDLE_MS", "300000"))
        )
        self.block_ms = block_ms
        self.redis = redis.from_url(self.url)
        self._put = 0
        self._acked = 0

    async def ensure_group(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def put(self, job: Job) -> None:
        await self.ensure_group()
        await self.redis.xadd(
            self.stream,
            {
                "run_id": job.run_id,
                "scenario": job.scenario_path,
                "index": str(job.index),
                "attempt": str(job.attempt),
            },
        )
        self._put += 1

    async def get(self, consumer: str | None = None) -> Job:
        await self.ensure_group()
        name = consumer or self.consumer
        claimed = await self._claim(name)
        if claimed is not None:
            return claimed
        messages = await self.redis.xreadgroup(
            self.group,
            name,
            {self.stream: ">"},
            count=1,
            block=self.block_ms,
        )
        job = _first(messages)
        if job is None:
            raise TimeoutError("no job")
        return job

    async def ack(self, job: Job) -> None:
        if job.delivery_id:
            await self.redis.xack(self.stream, self.group, job.delivery_id)
        self._acked += 1

    async def join(self) -> None:
        while self._acked < self._put:
            await _sleep()

    async def cancel(self, run_id: str) -> None:
        await self.redis.set(f"qa:cancel:{run_id}", "1")

    async def cancelled(self, run_id: str) -> bool:
        return bool(await self.redis.get(f"qa:cancel:{run_id}"))

    async def depth(self) -> int:
        return int(await self.redis.xlen(self.stream))

    async def close(self) -> None:
        await self.redis.aclose()

    async def _claim(self, consumer: str) -> Job | None:
        result = await self.redis.xautoclaim(
            self.stream,
            self.group,
            consumer,
            self.min_idle_ms,
            start_id="0-0",
            count=1,
        )
        messages = result[1] if isinstance(result, (list, tuple)) and len(result) > 1 else []
        if not messages:
            return None
        delivery, fields = messages[0]
        return _job(delivery, fields)


def _first(messages: Any) -> Job | None:
    if not messages:
        return None
    _stream, entries = messages[0]
    if not entries:
        return None
    delivery, fields = entries[0]
    return _job(delivery, fields)


def _job(delivery: object, fields: dict[Any, Any]) -> Job:
    decoded = {
        (key.decode() if isinstance(key, bytes) else str(key)): (
            value.decode() if isinstance(value, bytes) else str(value)
        )
        for key, value in fields.items()
    }
    return Job(
        run_id=decoded["run_id"],
        scenario_path=decoded["scenario"],
        index=int(decoded["index"]),
        attempt=int(decoded.get("attempt") or 1),
        delivery_id=delivery.decode() if isinstance(delivery, bytes) else str(delivery),
    )


def dumps(payload: object) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()


async def _sleep() -> None:
    import asyncio

    await asyncio.sleep(0.02)
