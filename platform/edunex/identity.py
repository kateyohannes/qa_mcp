"""Users, roles, and server-side sessions. The password never leaves this service."""

import secrets
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field

from edunex.common import INTERNAL, connect, install_health, record, wait_for_database
from edunex.security import hash_password, hash_token, password_problems, verify_password

app = FastAPI(title="identity", version="1.0.0")
install_health(app, "SELECT 1 FROM identity.users")

OWNER_ROLE = "11111111-1111-4111-8111-111111111111"
SCHOOL_USER = "22222222-2222-4222-8222-222222222222"
SESSION_HOURS = 12


class SessionIn(BaseModel):
    login: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=1, max_length=200)


class PasswordIn(BaseModel):
    current: str
    new: str = Field(max_length=200)


class UserIn(BaseModel):
    login: str = Field(min_length=2, max_length=80)
    name: str = Field(min_length=1, max_length=120)
    password: str


class RoleIn(BaseModel):
    name: str = Field(min_length=2, max_length=40, pattern=r"^[a-z][a-z0-9_-]*$")


def _roles(conn: Any, user_id: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT roles.name FROM identity.roles AS roles
        JOIN identity.role_assignments AS assigned ON assigned.role_id = roles.id
        WHERE assigned.user_id = %s
        ORDER BY roles.name
        """,
        (user_id,),
    ).fetchall()
    return [str(row["name"]) for row in rows]


def seed() -> None:
    wait_for_database()
    with connect() as conn:
        conn.execute(
            "INSERT INTO identity.roles (id, name) VALUES (%s, 'owner') ON CONFLICT (name) DO NOTHING",
            (OWNER_ROLE,),
        )
        existing = conn.execute(
            "SELECT id FROM identity.users WHERE login = %s", ("almaz",)
        ).fetchone()
        if existing is None:
            password = hash_password("mrgj-nkfh-742j")
            conn.execute(
                """
                INSERT INTO identity.users (id, login, name, password_hash)
                VALUES (%s, 'almaz', 'Almaz Bekele', %s)
                """,
                (SCHOOL_USER, password),
            )
            conn.execute(
                """
                INSERT INTO identity.role_assignments (id, user_id, role_id)
                VALUES (%s, %s, %s) ON CONFLICT DO NOTHING
                """,
                (str(uuid.uuid4()), SCHOOL_USER, OWNER_ROLE),
            )
        conn.commit()


@app.on_event("startup")
def _startup() -> None:
    seed()


def _session_user(conn: Any, token: str) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT users.id, users.login, users.status, sessions.id AS session_id
        FROM identity.sessions AS sessions
        JOIN identity.users AS users ON users.id = sessions.user_id
        WHERE sessions.token_hash = %s
          AND sessions.revoked_at IS NULL
          AND sessions.expires_at > now()
        """,
        (hash_token(token),),
    ).fetchone()
    return dict(row) if row else None


@app.get("/internal/sessions/current")
def current(request: Request) -> dict[str, Any]:
    if request.headers.get("x-edunex-internal") != INTERNAL:
        raise HTTPException(status_code=401, detail="authentication required")
    token = request.headers.get("x-session-token", "")
    if not token:
        raise HTTPException(status_code=401, detail="authentication required")
    with connect() as conn:
        found = _session_user(conn, token)
        if found is None or found["status"] != "active":
            raise HTTPException(status_code=401, detail="authentication required")
        return {
            "id": str(found["id"]),
            "login": found["login"],
            "roles": _roles(conn, str(found["id"])),
        }


@app.post("/api/v1/session")
def sign_in(body: SessionIn, response: Response) -> dict[str, Any]:
    with connect() as conn:
        row = conn.execute(
            "SELECT id, password_hash, status, name FROM identity.users WHERE login = %s",
            (body.login.strip().lower(),),
        ).fetchone()
        if row is None or row["status"] != "active" or not verify_password(body.password, row["password_hash"]):
            raise HTTPException(status_code=401, detail="invalid login or password")
        token = secrets.token_urlsafe(32)
        session_id = str(uuid.uuid4())
        expires = datetime.now(UTC) + timedelta(hours=SESSION_HOURS)
        conn.execute(
            """
            INSERT INTO identity.sessions (id, user_id, token_hash, expires_at)
            VALUES (%s, %s, %s, %s)
            """,
            (session_id, row["id"], hash_token(token), expires),
        )
        roles = _roles(conn, str(row["id"]))
        conn.commit()
    response.set_cookie(
        "edunex_session",
        token,
        httponly=True,
        samesite="lax",
        path="/",
        max_age=SESSION_HOURS * 3600,
    )
    return {
        "token": token,
        "token_type": "Bearer",
        "expires_at": expires.isoformat(),
        "user": {"id": str(row["id"]), "login": body.login.strip().lower(), "name": row["name"], "roles": roles},
    }


@app.delete("/api/v1/session", status_code=204)
def sign_out(request: Request, response: Response) -> Response:
    token = request.cookies.get("edunex_session") or _bearer(request)
    if token:
        with connect() as conn:
            conn.execute(
                "UPDATE identity.sessions SET revoked_at = now() WHERE token_hash = %s AND revoked_at IS NULL",
                (hash_token(token),),
            )
            conn.commit()
    response.delete_cookie("edunex_session", path="/")
    response.status_code = 204
    return response


@app.put("/api/v1/me/password")
def change_password(body: PasswordIn, request: Request) -> dict[str, str]:
    from edunex.common import principal

    actor = principal(request)
    problems = password_problems(body.new)
    if problems:
        raise HTTPException(status_code=422, detail=problems)
    with connect() as conn:
        row = conn.execute(
            "SELECT password_hash FROM identity.users WHERE id = %s", (actor.id,)
        ).fetchone()
        if row is None or not verify_password(body.current, row["password_hash"]):
            raise HTTPException(status_code=401, detail="current password is wrong")
        conn.execute(
            "UPDATE identity.users SET password_hash = %s WHERE id = %s",
            (hash_password(body.new), actor.id),
        )
        record(conn, actor, "password.change", "user", actor.id)
        conn.commit()
    return {"status": "changed"}


@app.get("/api/v1/me")
def me(request: Request) -> dict[str, Any]:
    from edunex.common import principal

    actor = principal(request)
    with connect() as conn:
        row = conn.execute(
            "SELECT id, login, name, status FROM identity.users WHERE id = %s", (actor.id,)
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=401, detail="authentication required")
    return {"id": str(row["id"]), "login": row["login"], "name": row["name"], "status": row["status"], "roles": list(actor.roles)}


@app.get("/api/v1/users")
def list_users(request: Request) -> dict[str, Any]:
    from edunex.common import principal, require

    actor = principal(request)
    require(actor, "owner")
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, login, name, status FROM identity.users ORDER BY login"
        ).fetchall()
    return {"users": [_user(row) for row in rows]}


@app.post("/api/v1/users", status_code=201)
def create_user(body: UserIn, request: Request) -> dict[str, Any]:
    from edunex.common import principal, require

    actor = principal(request)
    require(actor, "owner")
    problems = password_problems(body.password)
    if problems:
        raise HTTPException(status_code=422, detail=problems)
    user_id = str(uuid.uuid4())
    try:
        with connect() as conn:
            conn.execute(
                """
                INSERT INTO identity.users (id, login, name, password_hash)
                VALUES (%s, %s, %s, %s)
                """,
                (user_id, body.login.strip().lower(), body.name.strip(), hash_password(body.password)),
            )
            record(conn, actor, "user.create", "user", user_id)
            conn.commit()
    except Exception as exc:
        if getattr(exc, "sqlstate", None) == "23505":
            raise HTTPException(status_code=409, detail="login already exists") from exc
        raise
    return {"id": user_id, "login": body.login.strip().lower(), "name": body.name.strip(), "status": "active"}


@app.get("/api/v1/roles")
def list_roles(request: Request) -> dict[str, Any]:
    from edunex.common import principal

    principal(request)
    with connect() as conn:
        rows = conn.execute("SELECT id, name FROM identity.roles ORDER BY name").fetchall()
    return {"roles": [{"id": str(row["id"]), "name": row["name"]} for row in rows]}


@app.post("/api/v1/roles", status_code=201)
def create_role(body: RoleIn, request: Request) -> dict[str, str]:
    from edunex.common import principal, require

    actor = principal(request)
    require(actor, "owner")
    role_id = str(uuid.uuid4())
    try:
        with connect() as conn:
            conn.execute("INSERT INTO identity.roles (id, name) VALUES (%s, %s)", (role_id, body.name))
            record(conn, actor, "role.create", "role", role_id)
            conn.commit()
    except Exception as exc:
        if getattr(exc, "sqlstate", None) == "23505":
            raise HTTPException(status_code=409, detail="role already exists") from exc
        raise
    return {"id": role_id, "name": body.name}


def _bearer(request: Request) -> str | None:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return header.split(" ", 1)[1].strip() or None
    return None


def _user(row: dict[str, Any]) -> dict[str, Any]:
    return {"id": str(row["id"]), "login": row["login"], "name": row["name"], "status": row["status"]}
