"""#2: WebSocket, SSE and TCP steps against real local servers."""

import asyncio
import json
from collections.abc import AsyncIterator

import pytest

from qa_mcp.config.models import Scenario, Step
from qa_mcp.policy import Action, scenario_action
from qa_mcp.runner.stream import execute_stream_step, stream_url


def _step(**fields: object) -> Step:
    return Step.model_validate({"name": "s", "call": "GET /stream", **fields})


@pytest.fixture
async def ws_url() -> AsyncIterator[str]:
    import websockets

    async def handler(socket: object) -> None:
        request = json.loads(await socket.recv())  # type: ignore[attr-defined]
        assert request == {"subscribe": "orders"}
        await socket.send(json.dumps({"type": "heartbeat"}))  # type: ignore[attr-defined]
        await socket.send(json.dumps({"type": "order.created", "order_id": 7}))  # type: ignore[attr-defined]
        await asyncio.sleep(1)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = next(iter(server.sockets)).getsockname()[1]
        yield f"http://127.0.0.1:{port}"


async def _raw_server(writer_fn: object) -> tuple[asyncio.Server, int]:
    server = await asyncio.start_server(writer_fn, "127.0.0.1", 0)  # type: ignore[arg-type]
    return server, server.sockets[0].getsockname()[1]


async def test_websocket_send_receive_and_extract(ws_url: str) -> None:
    context: dict[str, object] = {"topic": "orders"}
    capture: dict[str, object] = {}
    step = _step(
        protocol="ws",
        send=[{"subscribe": "{{ topic }}"}],
        receive={"count": 1, "within": "3s", "match": {"$.type": "order.created"}},
        extract={"order_id": "$.order_id"},
    )
    result = await execute_stream_step(
        step, base_url=ws_url, context=context, secret=str, capture=capture
    )
    assert result.ok, result.failures
    assert context["order_id"] == 7 and capture["response"] == {
        "type": "order.created",
        "order_id": 7,
    }
    assert result.request.method == "WS" and result.request.url.startswith("ws://")
    assert "traceparent" in result.request.headers


async def test_websocket_too_few_messages_fails(ws_url: str) -> None:
    step = _step(
        protocol="ws",
        send=[{"subscribe": "orders"}],
        receive={"count": 2, "within": "0.5s", "match": {"$.type": "order.created"}},
    )
    result = await execute_stream_step(step, base_url=ws_url, context={}, secret=str)
    assert not result.ok and result.failures[0].kind == "stream"
    assert "received 1 matching of 2" in result.failures[0].detail


async def test_server_sent_events() -> None:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
        writer.write(b'event: ping\ndata: {"type": "ping"}\n\n')
        writer.write(b'data: {"type": "status",\ndata: "status": "paid"}\n\n')
        await writer.drain()
        await asyncio.sleep(0.5)
        writer.close()

    server, port = await _raw_server(handle)
    async with server:
        step = _step(
            protocol="sse", receive={"count": 1, "within": "2s", "match": {"$.status": "paid"}}
        )
        result = await execute_stream_step(
            step, base_url=f"http://127.0.0.1:{port}", context={}, secret=str
        )
    assert result.ok, result.failures


async def test_raw_tcp_lines() -> None:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        line = await reader.readuntil(b"\n")
        writer.write(b"ACK " + line)
        writer.write(json.dumps({"balance": 120}).encode() + b"\n")
        await writer.drain()
        await asyncio.sleep(0.3)
        writer.close()

    server, port = await _raw_server(handle)
    async with server:
        step = _step(
            protocol="tcp",
            send=["*123#"],
            receive={"count": 1, "within": "2s", "match": {"$.balance": 120}},
            extract={"balance": "$.balance"},
        )
        context: dict[str, object] = {}
        result = await execute_stream_step(
            step, base_url=f"tcp://127.0.0.1:{port}", context=context, secret=str
        )
    assert result.ok, result.failures
    assert context["balance"] == 120


def test_urls_and_policy() -> None:
    assert stream_url("ws", "https://api.test/v1", "/ws") == "wss://api.test/v1/ws"
    assert stream_url("sse", "http://api.test", "/events") == "http://api.test/events"
    with pytest.raises(ValueError, match="tcp://"):
        stream_url("tcp", "http://api.test", "/")
    listen = Scenario(scenario="x", steps=[_step(protocol="sse")])
    talk = Scenario(scenario="y", steps=[_step(protocol="ws", send=[{"buy": 1}])])
    assert scenario_action(listen) is Action.READ_REQUESTS
    assert scenario_action(talk) is Action.WRITE_REQUESTS
