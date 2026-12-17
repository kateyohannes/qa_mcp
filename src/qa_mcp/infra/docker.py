"""Docker log, health, and resource reads. The socket stays on test hosts."""

import asyncio
import re
from datetime import UTC, datetime
from typing import Any

import aiodocker

from qa_mcp.perf.stats import sample_point
from qa_mcp.watchers.base import ChangeEvent

_STAMP = re.compile(r"^(?P<ts>\d{4}-\d{2}-\d{2}T\S+)\s(?P<line>.*)$")


def docker_host() -> str | None:
    """Leave the host unset so aiodocker follows the active Docker context."""
    return None


async def docker_health(container: str) -> dict[str, str]:
    docker = aiodocker.Docker()
    try:
        found = await _find(docker, container)
        if found is None:
            return {"container": container, "status": "missing"}
        info = await found.show()
        state = info.get("State") if isinstance(info, dict) else None
        health = state.get("Health") if isinstance(state, dict) else None
        status = "unknown"
        if isinstance(health, dict) and isinstance(health.get("Status"), str):
            status = health["Status"]
        elif isinstance(state, dict) and isinstance(state.get("Status"), str):
            status = state["Status"]
        return {"container": container, "status": status}
    finally:
        await docker.close()


async def docker_stats(container: str) -> dict[str, object]:
    """Two Docker samples so CPU is a delta. Memory is taken from the second sample."""
    docker = aiodocker.Docker()
    try:
        found = await _find(docker, container)
        if found is None:
            return {"container": container, "status": "missing"}
        info = await found.show()
        host = info.get("HostConfig") if isinstance(info, dict) else None
        nano = host.get("NanoCpus") if isinstance(host, dict) else 0
        quota = float(nano or 0) / 1_000_000_000
        first = _stats_dict(await found.stats(stream=False))
        await asyncio.sleep(0.3)
        second = _stats_dict(await found.stats(stream=False))
    finally:
        await docker.close()
    if second is None:
        return {"container": container, "status": "no-stats"}
    point = sample_point(container, second, first, quota_cores=quota)
    point["status"] = "ok"
    return point


async def docker_logs(
    container: str, since: float, pattern: str | None = None, limit: int = 200
) -> list[ChangeEvent]:
    docker = aiodocker.Docker()
    try:
        found = await _find(docker, container)
        if found is None:
            return []
        raw = await found.log(
            stdout=True, stderr=True, since=int(since), timestamps=True, tail=min(limit, 1000)
        )
    finally:
        await docker.close()
    compiled = re.compile(pattern) if pattern else None
    events: list[ChangeEvent] = []
    for item in _lines(raw):
        parsed = _parse_line(item, since)
        if parsed is None:
            continue
        when, line = parsed
        if compiled is not None and compiled.search(line) is None:
            continue
        events.append(
            ChangeEvent(
                source="docker",
                kind="log",
                entity=container,
                op="log",
                after={"line": line[:500]},
                ts=when,
            )
        )
        if len(events) >= limit:
            break
    return events


async def _find(docker: aiodocker.Docker, name: str) -> Any:
    containers = await docker.containers.list(all=True)
    for container in containers:
        info = await container.show()
        if not isinstance(info, dict):
            continue
        raw_name = str(info.get("Name") or "").lstrip("/")
        if raw_name == name or raw_name.endswith(f"-{name}-1") or name in raw_name.split("-"):
            return container
        if raw_name.endswith(name) or f"-{name}-" in f"-{raw_name}-":
            return container
    return None


def _stats_dict(raw: object) -> dict[str, Any] | None:
    if isinstance(raw, list):
        raw = raw[-1] if raw else None
    return raw if isinstance(raw, dict) else None


def _lines(raw: object) -> list[str]:
    if isinstance(raw, str):
        return raw.splitlines()
    if isinstance(raw, list):
        return [item.decode() if isinstance(item, bytes) else str(item) for item in raw]
    return []


def _parse_line(item: str, since: float) -> tuple[datetime, str] | None:
    text = item.rstrip("\n")
    match = _STAMP.match(text)
    if match is None:
        return datetime.fromtimestamp(since, tz=UTC), text[:500]
    stamp = match.group("ts").replace("Z", "+00:00")
    try:
        when = datetime.fromisoformat(stamp[:32])
    except ValueError:
        when = datetime.fromtimestamp(since, tz=UTC)
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    if when.timestamp() + 0.001 < since:
        return None
    return when, match.group("line")[:500]
