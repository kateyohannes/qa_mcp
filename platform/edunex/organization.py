"""The school and its campuses. Branch codes are unique for the whole school."""

import uuid
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from edunex.common import (
    SCHOOL_ID,
    connect,
    install_health,
    principal,
    record,
    require,
    wait_for_database,
)

app = FastAPI(title="organization", version="1.0.0")
install_health(app, "SELECT 1 FROM organization.schools")

BranchType = Literal["CAMPUS", "OFFICE", "ANNEX"]


class BranchItem(BaseModel):
    code: str = Field(min_length=2, max_length=12, pattern=r"^[A-Z0-9]+$")
    name: str = Field(min_length=3, max_length=80)
    type: BranchType


class BranchesIn(BaseModel):
    branches: list[BranchItem] = Field(min_length=1, max_length=20)


class SchoolIn(BaseModel):
    name: str = Field(min_length=2, max_length=120)
    phone: str | None = None
    city: str | None = None


def seed() -> None:
    wait_for_database()
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO organization.schools (id, name, city)
            VALUES (%s, 'Hillside School', 'Addis Ababa')
            ON CONFLICT (id) DO NOTHING
            """,
            (SCHOOL_ID,),
        )
        conn.commit()


@app.on_event("startup")
def _startup() -> None:
    seed()


@app.get("/api/v1/school")
def school(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        row = conn.execute(
            "SELECT id, name, phone, city FROM organization.schools ORDER BY name LIMIT 1"
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="school is not set up")
    return _school(row)


@app.get("/api/v1/school/details")
def school_details(request: Request) -> dict[str, Any]:
    body = school(request)
    with connect() as conn:
        count = conn.execute("SELECT count(*) AS n FROM organization.branches").fetchone()
    body["branches"] = int(count["n"]) if count else 0
    return body


@app.put("/api/v1/school")
def update_school(body: SchoolIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    with connect() as conn:
        row = conn.execute(
            """
            UPDATE organization.schools
            SET name = %s, phone = %s, city = %s
            WHERE id = %s
            RETURNING id, name, phone, city
            """,
            (body.name.strip(), body.phone, body.city, SCHOOL_ID),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="school is not set up")
        record(conn, actor, "school.update", "school", SCHOOL_ID)
        conn.commit()
    return _school(row)


@app.get("/api/v1/branches")
def list_branches(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, code, name, type, status
            FROM organization.branches
            ORDER BY code
            """
        ).fetchall()
    return {"branches": [_branch(row) for row in rows]}


@app.post("/api/v1/branches")
def add_branches(body: BranchesIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    created: list[dict[str, Any]] = []
    with connect() as conn:
        for item in body.branches:
            taken = conn.execute(
                "SELECT 1 FROM organization.branches WHERE code = %s", (item.code,)
            ).fetchone()
            if taken:
                raise HTTPException(status_code=409, detail=f"branch {item.code} already exists")
            branch_id = str(uuid.uuid4())
            trace = request.headers.get("traceparent")
            trace_id = trace.split("-")[1] if trace and trace.count("-") >= 2 else None
            conn.execute(
                """
                INSERT INTO organization.branches (id, school_id, code, name, type, trace_id)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (branch_id, SCHOOL_ID, item.code, item.name.strip(), item.type, trace_id),
            )
            record(conn, actor, "branch.create", "branch", branch_id)
            created.append(
                {
                    "id": branch_id,
                    "code": item.code,
                    "name": item.name.strip(),
                    "type": item.type,
                    "status": "active",
                }
            )
        conn.commit()
    return {"branches": created}


@app.put("/api/v1/branches/{branch_id}/status")
def set_status(branch_id: str, request: Request, status: Literal["active", "closed"]) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    with connect() as conn:
        row = conn.execute(
            """
            UPDATE organization.branches SET status = %s WHERE id = %s
            RETURNING id, code, name, type, status
            """,
            (status, branch_id),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="branch not found")
        record(conn, actor, "branch.status", "branch", branch_id)
        conn.commit()
    return _branch(row)


def _school(row: dict[str, Any]) -> dict[str, Any]:
    return {"id": str(row["id"]), "name": row["name"], "phone": row["phone"], "city": row["city"]}


def _branch(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "code": row["code"],
        "name": row["name"],
        "type": row["type"],
        "status": row["status"],
    }
