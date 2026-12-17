"""Post a finished run to Slack when a webhook is configured."""

import os
from typing import Any

import httpx


async def notify_run(run_id: str, status: str, report: str) -> dict[str, Any]:
    """No-op unless QA_MCP_SLACK_WEBHOOK is set. Failures here must not fail the run."""
    url = os.environ.get("QA_MCP_SLACK_WEBHOOK", "").strip()
    if not url:
        return {"posted": False}
    text = f"qa-mcp run {run_id} {status}\n{report}"
    async with httpx.AsyncClient(timeout=5) as client:
        response = await client.post(url, json={"text": text})
        response.raise_for_status()
    return {"posted": True, "run_id": run_id, "status": status}
