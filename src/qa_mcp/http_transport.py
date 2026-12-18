"""MCP over streamable HTTP, for a client that cannot start qa-mcp next to itself.

Off by default (stdio). `QA_MCP_TRANSPORT=http` turns it on, and then:
- `QA_MCP_HTTP_TOKEN` is required (24+ characters). Every request needs
  `Authorization: Bearer <token>`; the token is compared in constant time.
- `QA_MCP_HTTP_HOST` defaults to 127.0.0.1. Bind wider only behind TLS (a reverse proxy).
- `QA_MCP_HTTP_PORT` defaults to 8765; the endpoint is `/mcp`.

The token gives the same tool access as a stdio client. Approvals still need
`qa-mcp-cli approve` on the server's own host, so a remote client cannot approve itself.
"""

import hmac
import os
from typing import Any

from starlette.types import ASGIApp, Receive, Scope, Send

MIN_TOKEN_LENGTH = 24


class HttpConfigError(RuntimeError):
    """The HTTP transport is not safely configured."""


def settings() -> tuple[str, int, str]:
    """Host, port and token from the environment. Raises HttpConfigError when unsafe."""
    token = os.environ.get("QA_MCP_HTTP_TOKEN", "")
    if len(token) < MIN_TOKEN_LENGTH:
        raise HttpConfigError(
            f"QA_MCP_TRANSPORT=http needs QA_MCP_HTTP_TOKEN of at least {MIN_TOKEN_LENGTH} "
            "characters (for example: openssl rand -hex 32)"
        )
    host = os.environ.get("QA_MCP_HTTP_HOST", "127.0.0.1")
    try:
        port = int(os.environ.get("QA_MCP_HTTP_PORT", "8765"))
    except ValueError as exc:
        raise HttpConfigError("QA_MCP_HTTP_PORT must be a number") from exc
    return host, port, token


class BearerAuth:
    """ASGI middleware: HTTP requests without the right bearer token get 401."""

    def __init__(self, app: ASGIApp, token: str) -> None:
        self.app = app
        self._expected = f"Bearer {token}".encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":  # lifespan must reach the MCP session manager
            await self.app(scope, receive, send)
            return
        given = b""
        for name, value in scope.get("headers", []):
            if name == b"authorization":
                given = value
                break
        if not hmac.compare_digest(given, self._expected):
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"www-authenticate", b'Bearer realm="qa-mcp"'),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": b'{"error":"unauthorized"}'})
            return
        await self.app(scope, receive, send)


def serve(server: Any) -> None:
    """Run `server` (an MCPServer) over streamable HTTP behind BearerAuth. Blocks."""
    import uvicorn

    host, port, token = settings()
    app = BearerAuth(server.streamable_http_app(host=host), token)
    uvicorn.run(app, host=host, port=port, log_level="warning", server_header=False)
