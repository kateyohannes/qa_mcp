"""One-time codes from test mail/SMS catchers (see CaptureCode)."""

import asyncio
import re
import time
from collections.abc import Callable
from typing import Any

import httpx

from qa_mcp.config.models import CaptureCode, Environment
from qa_mcp.engine.suite import parse_duration
from qa_mcp.runner.step import _render_value
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.hub import reveal


def sink(capture: CaptureCode, environment: Environment) -> None:
    if environment.is_production:
        raise PermissionError("capture_code reads a test mail/SMS sink; refused on production")
    connection = environment.connections.get(capture.connection)
    if connection is None or connection.kind != "http":
        raise ValueError(f"capture_code needs an `http` connection named {capture.connection!r}")


def codes_in(text: str, regex: str) -> list[str]:
    pattern = re.compile(regex)
    found: list[str] = []
    for match in pattern.finditer(text):
        value = match.group(1) if match.groups() else match.group(0)
        if value not in found:
            found.append(value)
    return found


async def _fetch(
    capture: CaptureCode,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> str:
    connection = environment.connections[capture.connection]
    base = reveal(connection.url, environment, resolver)
    headers_option = connection.options.get("headers")
    headers = (
        {str(k): reveal(str(v), environment, resolver) for k, v in headers_option.items()}
        if isinstance(headers_option, dict)
        else {}
    )
    path = str(_render_value(capture.path, context, secret))
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.get(base.rstrip("/") + path, headers=headers)
    return response.text


async def before(
    capture: CaptureCode,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> set[str]:
    """Codes already in the sink before the step (so an old code is never reused)."""
    sink(capture, environment)
    try:
        return set(
            codes_in(await _fetch(capture, environment, resolver, context, secret), capture.regex)
        )
    except httpx.HTTPError:
        return set()


async def after(
    capture: CaptureCode,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
    seen: set[str],
    interval: float = 0.5,
) -> str | None:
    deadline = time.monotonic() + parse_duration(capture.within)
    while True:
        try:
            text = await _fetch(capture, environment, resolver, context, secret)
        except httpx.HTTPError:
            text = ""
        fresh = [code for code in codes_in(text, capture.regex) if code not in seen]
        if fresh:
            context[capture.var] = fresh[-1]
            return fresh[-1]
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(interval)
