"""Shared database access and the gateway identity header each service trusts."""

import os
import time
from dataclasses import dataclass
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Request
from psycopg.rows import dict_row

SCHOOL_ID = "33333333-3333-4333-8333-333333333333"
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://edunex:edunex-dev-only@127.0.0.1:54321/edunex",
)
INTERNAL = os.environ.get("EDUNEX_INTERNAL_TOKEN", "dev-internal-token")


@dataclass(frozen=True)
class Principal:
    id: str
    login: str
    roles: tuple[str, ...]

    def allows(self, *_needed: str) -> bool:
        if "owner" in self.roles:
            return True
        return any(role in self.roles for role in _needed)


def wait_for_database() -> None:
    last: Exception | None = None
    for _ in range(30):
        try:
            with psycopg.connect(DATABASE_URL, connect_timeout=3) as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error as exc:
            last = exc
            time.sleep(1)
    raise RuntimeError("postgres is not ready") from last


def connect() -> psycopg.Connection[tuple[Any, ...]]:
    return psycopg.connect(DATABASE_URL, connect_timeout=5, row_factory=dict_row)


def principal(request: Request) -> Principal:
    """The gateway checked the session and named the user. Direct calls are refused."""
    if request.headers.get("x-edunex-internal") != INTERNAL:
        raise HTTPException(status_code=401, detail="authentication required")
    user = request.headers.get("x-edunex-user")
    if not user:
        raise HTTPException(status_code=401, detail="authentication required")
    roles = tuple(part for part in request.headers.get("x-edunex-roles", "").split(",") if part)
    return Principal(id=user, login=request.headers.get("x-edunex-login", ""), roles=roles)


def require(actor: Principal, *roles: str) -> None:
    if not actor.allows(*roles):
        raise HTTPException(status_code=403, detail="not allowed")


def record(conn: psycopg.Connection[Any], actor: Principal, action: str, entity: str, entity_id: str) -> None:
    conn.execute(
        "INSERT INTO audit.entries (actor, action, entity, entity_id) VALUES (%s, %s, %s, %s)",
        (actor.id, action, entity, entity_id),
    )


def install_health(app: FastAPI, check: str) -> None:
    @app.get("/health/live")
    def live() -> dict[str, str]:
        return {"status": "live"}

    @app.get("/health/ready")
    def ready() -> dict[str, str]:
        with connect() as conn:
            conn.execute(check)
        return {"status": "ready"}
