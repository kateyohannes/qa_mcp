"""Deep health: can qa-mcp run tests and trust its watchers right now?

`health` stays a cheap liveness answer; `readiness` checks the store, the job queue, the
worker pool and every opened watcher. `ready` is false when any of them is down, so a
scheduler (or the agent) can wait instead of producing infra errors.
"""

import asyncio
import os
import time
from typing import Any


async def _timed(check: Any, limit_s: float = 3.0) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        async with asyncio.timeout(limit_s):
            detail = await check()
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:300]}
    entry: dict[str, Any] = {"ok": True, "ms": round((time.perf_counter() - started) * 1000, 1)}
    if isinstance(detail, dict):
        entry.update(detail)
    return entry


async def readiness() -> dict[str, Any]:
    from qa_mcp.engine.queue import queue_mode
    from qa_mcp.engine.runs import get_engine
    from qa_mcp.watchers.hub import get_hub

    async def store() -> dict[str, Any]:
        engine = get_engine()
        await engine.store.ping()
        url = engine.store.url
        return {"backend": url.split(":", 1)[0]}

    async def queue() -> dict[str, Any]:
        mode = await asyncio.to_thread(queue_mode)
        if mode == "redis":
            from redis.asyncio import Redis

            client = Redis.from_url(
                os.environ.get("QA_MCP_REDIS", "redis://localhost:6379/0"),
                socket_connect_timeout=2,
            )
            try:
                await client.ping()
            finally:
                await client.aclose()
        return {"mode": mode}

    async def workers() -> dict[str, Any]:
        execution = os.environ.get("QA_MCP_EXECUTION", "embedded")
        detail: dict[str, Any] = {"execution": execution}
        if execution == "spawn":
            from qa_mcp.engine.spawn import POOL

            detail["alive"] = POOL.alive()
        return detail

    checks = {
        "store": await _timed(store),
        "queue": await _timed(queue),
        "workers": await _timed(workers),
    }
    watchers = get_hub().health()
    down = sorted(name for name, entry in watchers.items() if entry.get("state") != "running")
    ready = all(item["ok"] for item in checks.values()) and not down
    # Not part of `ready`: tests can run, but approvals are only as safe as these rules.
    from qa_mcp.approval_guard import check as approval_guard

    return {
        "ready": ready,
        "checks": checks,
        "watchers": watchers,
        "watchers_down": down,
        "approval_guard": await asyncio.to_thread(approval_guard),
    }
