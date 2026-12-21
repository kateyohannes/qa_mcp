"""Human approval for baselines, map patches, and fault injection.

A tool call with no approval returns a code and does nothing. A person confirms
that code in a terminal. The approval then works once, for one action and target.
"""

import asyncio
import os
import secrets
import sqlite3
import uuid
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from qa_mcp.store.db import default_db_url

_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
_TTL = timedelta(minutes=15)


def _for_tool(pending: dict[str, Any]) -> dict[str, Any]:
    """Tool results name the approval. The code is only printed by the CLI."""
    return {key: value for key, value in pending.items() if key != "code"}


def request_sync(action: str, target: str, approval_id: str | None = None) -> dict[str, Any]:
    if approval_id:
        existing = lookup_sync(approval_id)
        if (
            existing
            and existing["action"] == action
            and existing["target"] == target
            and existing["status"] == "pending"
        ):
            return {
                "status": "approval_required",
                "approval_id": approval_id,
                "code": existing["code"],
                "action": action,
                "target": target,
                "how": f"qa-mcp-cli approve {approval_id}",
            }
    approval_id = uuid.uuid4().hex
    code = f"{_chunk()}-{_chunk()}"
    now = datetime.now(UTC)
    expires = now + _TTL
    with _connect() as conn:
        conn.execute(
            "INSERT INTO approvals (id, action, target, code, status, approved_by, "
            "created_at, expires_at) VALUES (?, ?, ?, ?, 'pending', '', ?, ?)",
            (approval_id, action, target, code, now.isoformat(), expires.isoformat()),
        )
    return {
        "status": "approval_required",
        "approval_id": approval_id,
        "code": code,
        "action": action,
        "target": target,
        "how": f"qa-mcp-cli approve {approval_id}",
    }


def approve_sync(approval_id: str, code: str, approved_by: str, store: Path | None = None) -> None:
    now = datetime.now(UTC).isoformat()
    with _connect(store) as conn:
        row = conn.execute("SELECT * FROM approvals WHERE id = ?", (approval_id,)).fetchone()
        if row is None:
            raise PermissionError("unknown approval")
        if row["status"] != "pending":
            raise PermissionError("approval already used")
        if row["expires_at"] <= now:
            raise PermissionError("approval expired")
        if row["code"] != code.strip().upper():
            raise PermissionError("approval code does not match")
        conn.execute(
            "UPDATE approvals SET status = 'approved', approved_by = ? WHERE id = ?",
            (approved_by, approval_id),
        )


def lookup_sync(approval_id: str) -> dict[str, str] | None:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM approvals WHERE id = ?", (approval_id,)).fetchone()
    if row is None:
        return None
    return {key: str(row[key]) for key in row.keys()}


def stores() -> list[Path]:
    """Where the CLI looks for approvals: this process's store, then other projects' stores."""
    if os.environ.get("QA_MCP_DB"):
        return [_db_path()]
    from qa_mcp.paths import report_stores

    return report_stores()


def find_sync(approval_id: str | None = None) -> list[tuple[Path, dict[str, str]]]:
    """(store, approval) across every store: one id, or all unexpired pending ones. Read-only."""
    found: list[tuple[Path, dict[str, str]]] = []
    for store in stores():
        if not store.is_file():
            continue
        try:
            with closing(sqlite3.connect(f"{store.as_uri()}?mode=ro", uri=True)) as conn:
                conn.row_factory = sqlite3.Row
                if approval_id:
                    rows = conn.execute(
                        "SELECT * FROM approvals WHERE id = ?", (approval_id,)
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT * FROM approvals WHERE status = 'pending' AND expires_at > ? "
                        "ORDER BY created_at",
                        (datetime.now(UTC).isoformat(),),
                    ).fetchall()
        except sqlite3.OperationalError:  # no approvals table: nothing was ever requested there
            continue
        found.extend((store, {key: str(row[key]) for key in row.keys()}) for row in rows)
    return found


def consume_sync(action: str, target: str, approval_id: str | None = None) -> str | None:
    """Return the approving user, or None when nobody has approved this target yet."""
    now = datetime.now(UTC).isoformat()
    with _connect() as conn:
        if approval_id:
            row = conn.execute("SELECT * FROM approvals WHERE id = ?", (approval_id,)).fetchone()
            if row is None:
                raise PermissionError("unknown approval")
            if row["action"] != action or row["target"] != target:
                raise PermissionError("approval target does not match")
            rows = [row]
        else:
            rows = conn.execute(
                "SELECT * FROM approvals WHERE action = ? AND target = ? ORDER BY created_at",
                (action, target),
            ).fetchall()
        approved = [row for row in rows if row["status"] == "approved"]
        if not approved:
            if any(row["status"] == "consumed" for row in rows):
                raise PermissionError("approval already used")
            return None
        current = approved[-1]
        if current["expires_at"] <= now:
            raise PermissionError("approval expired")
        conn.execute(
            "UPDATE approvals SET status = 'consumed' WHERE id = ?",
            (current["id"],),
        )
        return str(current["approved_by"])


def preapprove(action: str, target: str, approved_by: str = "test") -> None:
    """Test helper. Not an MCP tool."""
    pending = request_sync(action, target)
    approve_sync(str(pending["approval_id"]), str(pending["code"]), approved_by)


async def gate(
    action: str, target: str, ctx: Any | None = None, approval_id: str | None = None
) -> str | dict[str, Any]:
    try:
        granted = await asyncio.to_thread(consume_sync, action, target, approval_id)
    except PermissionError as exc:
        return {"ok": False, "error": str(exc)}
    if granted:
        return granted
    pending = await asyncio.to_thread(request_sync, action, target, approval_id)
    if ctx is not None:
        accepted = await _elicit(ctx, pending)
        if isinstance(accepted, str):
            return accepted
    return _for_tool(pending)


def _chunk() -> str:
    return "".join(secrets.choice(_ALPHABET) for _ in range(3))


async def _elicit(ctx: Any, pending: dict[str, Any]) -> str | dict[str, Any] | None:
    from pydantic import BaseModel, Field

    class CodeReply(BaseModel):
        code: str = Field(description="Approval code shown for this action")

    try:
        result = await ctx.elicit(
            f"Type approval code {pending['code']} for {pending['approval_id']}",
            CodeReply,
        )
    except Exception:
        return None
    if getattr(result, "action", None) != "accept" or result.data is None:
        return None
    try:
        await asyncio.to_thread(
            approve_sync,
            str(pending["approval_id"]),
            str(result.data.code),
            "mcp-elicit",
        )
        return await asyncio.to_thread(consume_sync, str(pending["action"]), str(pending["target"]))
    except PermissionError:
        return None


def _connect(store: Path | None = None) -> sqlite3.Connection:
    path = store or _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS approvals (
            id TEXT PRIMARY KEY,
            action TEXT NOT NULL,
            target TEXT NOT NULL,
            code TEXT NOT NULL,
            status TEXT NOT NULL,
            approved_by TEXT NOT NULL,
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
        """
    )
    return conn


def _db_path() -> Path:
    url = default_db_url()
    if url.startswith("sqlite"):
        return Path(url.split("///", 1)[-1])
    from qa_mcp.paths import reports_root

    return reports_root() / "qa.db"
