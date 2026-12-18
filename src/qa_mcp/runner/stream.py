"""#2: WebSocket, server-sent-events and raw TCP steps.

Connect, send `step.send`, then collect messages until `receive.count` of them match
`receive.match` or `receive.within` passes. The first matching message feeds `extract`
and journeys (`$.response.*`)."""

import asyncio
import json
import time
import uuid
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

import httpx
from jsonpath_ng.parser import parse as parse_jsonpath

from qa_mcp.config.models import CorrelationConfig, ReceiveSpec, Step
from qa_mcp.correlation import request_headers
from qa_mcp.engine.suite import parse_duration
from qa_mcp.journey.expr import same
from qa_mcp.runner.models import Failure, RedactedRequest, StepResult
from qa_mcp.runner.step import _extract, _render, _render_value, _split_call, _string_headers
from qa_mcp.secrets.redact import REDACTOR

Message = dict[str, object]


async def execute_stream_step(
    step: Step,
    *,
    base_url: str,
    context: dict[str, Any],
    secret: Callable[[str], str],
    capture: dict[str, object] | None = None,
    correlation: CorrelationConfig | None = None,
) -> StepResult:
    trace_id = uuid.uuid4().hex
    traceparent = f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"
    receive = step.receive or ReceiveSpec(count=0)
    failures: list[Failure] = []
    messages: list[Message] = []
    url = ""
    headers: dict[str, str] = {}
    sent: list[object] = []
    started = time.perf_counter()
    try:
        _, path = _split_call(_render(step.call, context, secret))
        headers = {k: _render(v, context, secret) for k, v in step.headers.items()}
        headers.update(request_headers(correlation or CorrelationConfig(), trace_id, traceparent))
        sent = [_render_value(item, context, secret) for item in step.send]
        url = stream_url(step.protocol, base_url, path)
        collector = _Collector(receive, context, secret)
        if step.protocol == "ws":
            await _ws(url, headers, sent, collector)
        elif step.protocol == "sse":
            await _sse(url, headers, collector)
        else:
            await _tcp(url, sent, collector)
        messages = collector.seen
        if len(collector.matched) < receive.count:
            failures.append(
                Failure(
                    kind="stream",
                    detail=f"received {len(collector.matched)} matching of {receive.count} "
                    f"wanted ({len(messages)} total) within {receive.within}",
                )
            )
        first = collector.matched[0] if collector.matched else None
        if capture is not None:
            capture["request"] = sent[0] if len(sent) == 1 else sent
            capture["response"] = first
        if first is not None:
            _extract(step, first, context, failures)
    except Exception as exc:
        failures.append(Failure(kind="error", detail=str(REDACTOR.scrub(str(exc)))))
    excerpt = json.dumps(messages[:5], default=str)[:2048]
    return StepResult(
        name=step.name,
        ok=not failures,
        status=None,
        elapsed_ms=round((time.perf_counter() - started) * 1000, 3),
        trace_id=trace_id,
        failures=failures,
        request=RedactedRequest(
            method=step.protocol.upper(),
            url=str(REDACTOR.scrub(url)),
            headers=_string_headers(REDACTOR.scrub(headers)),
            body=REDACTOR.scrub(sent),
        ),
        response_excerpt=str(REDACTOR.scrub(excerpt)),
    )


def stream_url(protocol: str, base_url: str, path: str) -> str:
    parts = urlsplit(base_url)
    if protocol == "tcp":
        if parts.scheme != "tcp" or not parts.hostname or not parts.port:
            raise ValueError("tcp steps need a base URL like tcp://host:port")
        return f"tcp://{parts.hostname}:{parts.port}"
    if protocol == "ws":
        scheme = {"http": "ws", "https": "wss"}.get(parts.scheme, parts.scheme)
        return f"{scheme}://{parts.netloc}{parts.path.rstrip('/')}{path}"
    return base_url.rstrip("/") + path


class _Collector:
    def __init__(self, receive: ReceiveSpec, context: dict[str, Any], secret: Callable[[str], str]):
        self.receive = receive
        self.wanted = {k: _render_value(v, context, secret) for k, v in receive.match.items()}
        self.seen: list[Message] = []
        self.matched: list[Message] = []
        self.deadline = time.monotonic() + parse_duration(receive.within)

    def remaining(self) -> float:
        return max(0.0, self.deadline - time.monotonic())

    def done(self) -> bool:
        return (
            self.receive.count > 0 and len(self.matched) >= self.receive.count
        ) or self.remaining() <= 0

    def add(self, raw: str | bytes) -> None:
        message = to_message(raw)
        self.seen.append(message)
        if all(_matches(message, path, value) for path, value in self.wanted.items()):
            self.matched.append(message)


def to_message(raw: str | bytes) -> Message:
    text = raw.decode(errors="replace") if isinstance(raw, bytes) else raw
    try:
        loaded = json.loads(text)
    except ValueError:
        return {"data": text[:2000]}
    return {str(k): v for k, v in loaded.items()} if isinstance(loaded, dict) else {"data": loaded}


def _matches(message: Message, path: str, value: object) -> bool:
    found = parse_jsonpath(path).find(message)
    return bool(found) and same(found[0].value, value)


async def _ws(url: str, headers: dict[str, str], sent: list[object], c: _Collector) -> None:
    import websockets

    async with websockets.connect(url, additional_headers=headers, open_timeout=5) as socket:
        for item in sent:
            await socket.send(item if isinstance(item, str) else json.dumps(item))
        while not c.done():
            try:
                raw = await asyncio.wait_for(socket.recv(), timeout=c.remaining())
            except (TimeoutError, websockets.ConnectionClosed):
                return
            c.add(raw)


async def _sse(url: str, headers: dict[str, str], c: _Collector) -> None:
    timeout = httpx.Timeout(5.0, read=max(0.1, c.remaining()))
    async with httpx.AsyncClient(timeout=timeout) as client:
        async with client.stream(
            "GET", url, headers={**headers, "Accept": "text/event-stream"}
        ) as r:
            r.raise_for_status()
            data: list[str] = []
            lines = r.aiter_lines()
            while not c.done():
                try:
                    line = await asyncio.wait_for(anext(lines), timeout=c.remaining())
                except (TimeoutError, StopAsyncIteration, httpx.ReadTimeout):
                    return
                if line.startswith("data:"):
                    data.append(line[5:].lstrip())
                elif line == "" and data:
                    c.add("\n".join(data))
                    data = []


async def _tcp(url: str, sent: list[object], c: _Collector) -> None:
    parts = urlsplit(url)
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(parts.hostname, parts.port), timeout=5
    )
    delimiter = c.receive.delimiter.encode()
    try:
        for item in sent:
            payload = item if isinstance(item, str) else json.dumps(item)
            writer.write(payload.encode() + delimiter)
        await writer.drain()
        while not c.done():
            try:
                chunk = await asyncio.wait_for(reader.readuntil(delimiter), timeout=c.remaining())
            except (TimeoutError, asyncio.IncompleteReadError):
                return
            c.add(chunk[: -len(delimiter)])
    finally:
        writer.close()
