"""Stop, pause, or delay a container, then always put it back."""

import asyncio
import subprocess
import threading
import time
from collections.abc import Awaitable, Callable
from typing import Any

from qa_mcp.config.load import load_environment
from qa_mcp.config.models import ChaosHook, Environment
from qa_mcp.engine.suite import parse_duration


def _docker(args: list[str]) -> None:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "docker failed").strip()
        raise RuntimeError(detail[:300])


def _restore(container: str, action: str) -> None:
    if action == "stop":
        subprocess.run(["docker", "start", container], capture_output=True, text=True, check=False)
    elif action == "pause":
        subprocess.run(
            ["docker", "unpause", container], capture_output=True, text=True, check=False
        )
    elif action == "network_delay":
        subprocess.run(
            ["docker", "exec", container, "tc", "qdisc", "del", "dev", "eth0", "root"],
            capture_output=True,
            text=True,
            check=False,
        )


def _arm_watchdog(container: str, action: str, delay: float) -> None:
    """Start the container again if the caller never reaches its finally block."""

    def _run() -> None:
        time.sleep(delay)
        _restore(container, action)

    threading.Thread(target=_run, name=f"qa-restore-{container}", daemon=True).start()


def _require_tc(container: str) -> None:
    result = subprocess.run(
        ["docker", "exec", container, "sh", "-c", "command -v tc"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"network_delay needs tc inside {container}; the image does not provide it"
        )


def _guard(environment: Environment, approved_by: str) -> None:
    from qa_mcp.policy import Action, require

    if not approved_by:
        raise PermissionError("inject_failure needs approved_by")
    require(environment, Action.CHAOS)


async def begin_outage(
    environment: Environment, chaos: ChaosHook
) -> Callable[[], Awaitable[None]] | None:
    """Apply the outage. The returned coroutine restores the container."""
    _guard(environment, chaos.approved_by)
    container = chaos.container
    action = chaos.action
    if action == "network_delay":
        await asyncio.to_thread(_require_tc, container)
        await asyncio.to_thread(
            _docker,
            [
                "exec",
                container,
                "tc",
                "qdisc",
                "add",
                "dev",
                "eth0",
                "root",
                "netem",
                "delay",
                "200ms",
            ],
        )
        _arm_watchdog(container, action, parse_duration(chaos.duration) + 5)

        async def restore_net() -> None:
            await asyncio.to_thread(_restore, container, action)

        return restore_net
    if action == "restart":
        await asyncio.to_thread(_docker, ["restart", container])
        return None
    await asyncio.to_thread(_docker, [action, container])
    _arm_watchdog(container, action, parse_duration(chaos.duration) + 5)

    async def restore() -> None:
        await asyncio.to_thread(_restore, container, action)

    return restore


async def inject_failure(
    env: str,
    container: str,
    action: str,
    duration: str,
    ctx: Any | None = None,
    approval_id: str | None = None,
) -> dict[str, object]:
    """Hold a container outage for `duration`, then restore it."""
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.CHAOS)
    from qa_mcp.approvals import gate

    decision = await gate(
        "inject_failure",
        f"{env}:{container}:{action}:{duration}",
        ctx,
        approval_id,
    )
    if isinstance(decision, dict):
        return decision
    chaos = ChaosHook.model_validate(
        {
            "at_step": "inject",
            "container": container,
            "action": action,
            "duration": duration,
            "approved_by": decision,
        }
    )
    restore = await begin_outage(environment, chaos)
    try:
        if action in {"stop", "pause", "network_delay"}:
            await asyncio.sleep(parse_duration(duration))
    finally:
        if restore is not None:
            await restore()
    return {"ok": True, "container": container, "action": action, "restored": True}
