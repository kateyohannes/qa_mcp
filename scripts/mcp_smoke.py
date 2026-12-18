"""Start `qa-mcp` over stdio, list its tools, call health and readiness. Exit 1 on failure.

Used by CI and after a deploy: `uv run python scripts/mcp_smoke.py`.
"""

import asyncio
import json
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

REQUIRED = {"health", "readiness", "start_run", "get_run_summary", "plan_journey"}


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
        text = health.content[0].text if health.content else "{}"
        if json.loads(text).get("status") != "ok":
            print(f"health not ok: {text}", file=sys.stderr)
            return 1
        ready = await session.call_tool("readiness", {})
        print(f"{len(tools)} tools; health ok; readiness: {ready.content[0].text[:300]}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
