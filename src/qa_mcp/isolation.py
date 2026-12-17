"""Per-run namespaces and Redis leases for shared fixtures."""

from typing import Any

import redis.asyncio as redis


def namespace(run_id: str, worker: str) -> str:
    return f"qa-{run_id[:6]}-{worker}"


def ephemeral_project(run_id: str) -> str:
    """Compose project name for an ephemeral run. The caller starts that project."""
    return f"qa{run_id[:6]}"


async def lease(client: Any, resources: list[str], owner: str, ttl: int = 30) -> str | None:
    for name in resources:
        claimed = await client.set(f"qa:lease:{name}", owner, nx=True, ex=ttl)
        if claimed:
            return name
    return None


async def release(client: Any, name: str, owner: str) -> None:
    key = f"qa:lease:{name}"
    current = await client.get(key)
    text = current.decode() if isinstance(current, bytes) else current
    if text == owner:
        await client.delete(key)


async def cleanup(url: str, prefix: str = "qa-") -> int:
    client = redis.from_url(url)
    removed = 0
    try:
        async for key in client.scan_iter(match=f"{prefix}*"):
            await client.delete(key)
            removed += 1
    finally:
        await client.aclose()
    return removed
