"""Post a finished run locally, and to Slack, Telegram, or email when configured."""

import asyncio
import os
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import httpx

from qa_mcp.paths import project_root


async def notify_run(run_id: str, status: str, report: str) -> dict[str, Any]:
    """Always write a local summary. Remote channels are used when their env vars are set."""
    text = f"qa-mcp run {run_id} {status}\n{report}"
    channels = [_write(run_id, text)]
    async with httpx.AsyncClient(timeout=5) as client:
        slack = os.environ.get("QA_MCP_SLACK_WEBHOOK", "").strip()
        if slack:
            response = await client.post(slack, json={"text": text})
            response.raise_for_status()
            channels.append("slack")
        token = os.environ.get("QA_MCP_TELEGRAM_BOT_TOKEN", "").strip()
        chat = os.environ.get("QA_MCP_TELEGRAM_CHAT_ID", "").strip()
        if token and chat:
            response = await client.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat, "text": text},
            )
            response.raise_for_status()
            channels.append("telegram")
    host = os.environ.get("QA_MCP_SMTP_HOST", "").strip()
    recipient = os.environ.get("QA_MCP_EMAIL_TO", "").strip()
    if host and recipient:
        await asyncio.to_thread(_send_email, text)
        channels.append("email")
    return {"posted": True, "channels": channels, "run_id": run_id, "status": status}


def _write(run_id: str, text: str) -> str:
    configured = os.environ.get("QA_MCP_NOTIFY_DIR", "").strip()
    directory = Path(configured) if configured else project_root() / "reports" / "notifications"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{run_id}.txt").write_text(text, encoding="utf-8")
    return "file"


def _send_email(text: str) -> None:
    host = os.environ["QA_MCP_SMTP_HOST"].strip()
    port = int(os.environ.get("QA_MCP_SMTP_PORT", "587"))
    recipient = os.environ["QA_MCP_EMAIL_TO"].strip()
    sender = os.environ.get("QA_MCP_EMAIL_FROM", "qa-mcp@localhost").strip()
    user = os.environ.get("QA_MCP_SMTP_USER", "").strip()
    password = os.environ.get("QA_MCP_SMTP_PASSWORD", "")
    message = EmailMessage()
    message["Subject"] = text.splitlines()[0][:120]
    message["From"] = sender
    message["To"] = recipient
    message.set_content(text)
    with smtplib.SMTP(host, port, timeout=5) as smtp:
        if user:
            smtp.starttls()
            smtp.login(user, password)
        smtp.send_message(message)
