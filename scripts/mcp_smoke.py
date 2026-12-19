"""Start `qa-mcp` over stdio, list its tools, call health and readiness. Exit 1 on failure.

Used by CI and after a deploy: `uv run python scripts/mcp_smoke.py`.
"""

import asyncio
import json
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult, TextContent

REQUIRED = {"health", "readiness", "start_run", "get_run_summary", "plan_journey"}


def _text(result: CallToolResult) -> str:
    """First text block of a tool result, or an empty string."""
    for block in result.content:
        if isinstance(block, TextContent):
            return block.text
    return ""


async def main() -> int:
    params = StdioServerParameters(command=sys.executable, args=["-m", "qa_mcp.server"])
    async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        tools = {tool.name for tool in (await session.list_tools()).tools}
        missing = REQUIRED - tools
        if missing:
            print(f"missing tools: {sorted(missing)}", file=sys.stderr)
            return 1
        health = await session.call_tool("health", {})
        text = _text(health) or "{}"
        if json.loads(text).get("status") != "ok":
            print(f"health not ok: {text}", file=sys.stderr)
            return 1
        ready = await session.call_tool("readiness", {})
        print(f"{len(tools)} tools; health ok; readiness: {_text(ready)[:300]}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
