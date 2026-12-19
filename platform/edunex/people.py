"""Students, guardians, and teachers."""

import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from edunex.common import SCHOOL_ID, connect, install_health, principal, record, require

app = FastAPI(title="people", version="1.0.0")
install_health(app, "SELECT 1 FROM people.students")


class StudentIn(BaseModel):
    first_name: str = Field(min_length=1, max_length=80)
    last_name: str = Field(min_length=1, max_length=80)


class GuardianIn(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    phone: str | None = None


class LinkIn(BaseModel):
    guardian_id: str
    relation: str = Field(min_length=2, max_length=40)


class TeacherIn(BaseModel):
    name: str = Field(min_length=1, max_length=120)


@app.get("/api/v1/students")
def list_students(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, first_name, last_name, status FROM people.students ORDER BY last_name, first_name"
        ).fetchall()
    return {"students": [_student(row) for row in rows]}


@app.post("/api/v1/students", status_code=201)
def create_student(body: StudentIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "registrar")
    student_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO people.students (id, school_id, first_name, last_name)
            VALUES (%s, %s, %s, %s)
            """,
            (student_id, SCHOOL_ID, body.first_name.strip(), body.last_name.strip()),
        )
        record(conn, actor, "student.create", "student", student_id)
        conn.commit()
    return {"id": student_id, "first_name": body.first_name.strip(), "last_name": body.last_name.strip(), "status": "active"}


@app.get("/api/v1/students/{student_id}")
def get_student(student_id: str, request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        row = conn.execute(
            "SELECT id, first_name, last_name, status FROM people.students WHERE id = %s",
            (student_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="student not found")
    return _student(row)


@app.get("/api/v1/guardians")
def list_guardians(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, name, phone, status FROM people.guardians ORDER BY name"
        ).fetchall()
    return {"guardians": [_guardian(row) for row in rows]}


@app.post("/api/v1/guardians", status_code=201)
def create_guardian(body: GuardianIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "registrar")
    guardian_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO people.guardians (id, name, phone) VALUES (%s, %s, %s)",
            (guardian_id, body.name.strip(), body.phone),
        )
        record(conn, actor, "guardian.create", "guardian", guardian_id)
        conn.commit()
    return {"id": guardian_id, "name": body.name.strip(), "phone": body.phone, "status": "active"}


@app.post("/api/v1/students/{student_id}/guardian-links", status_code=201)
def link_guardian(student_id: str, body: LinkIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner", "registrar")
    link_id = str(uuid.uuid4())
    with connect() as conn:
        if conn.execute("SELECT 1 FROM people.students WHERE id = %s", (student_id,)).fetchone() is None:
            raise HTTPException(status_code=404, detail="student not found")
        conn.execute(
            """
            INSERT INTO people.guardian_links (id, student_id, guardian_id, relation)
            VALUES (%s, %s, %s, %s)
            """,
            (link_id, student_id, body.guardian_id, body.relation),
        )
        record(conn, actor, "guardian.link", "student", student_id)
        conn.commit()
    return {"id": link_id, "student_id": student_id, "guardian_id": body.guardian_id, "relation": body.relation}


@app.get("/api/v1/students/{student_id}/guardians")
def student_guardians(student_id: str, request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT guardians.id, guardians.name, guardians.phone, links.relation
            FROM people.guardian_links AS links
            JOIN people.guardians AS guardians ON guardians.id = links.guardian_id
            WHERE links.student_id = %s
            ORDER BY guardians.name
            """,
            (student_id,),
        ).fetchall()
    return {
        "guardians": [
            {"id": str(row["id"]), "name": row["name"], "phone": row["phone"], "relation": row["relation"]}
            for row in rows
        ]
    }


@app.get("/api/v1/teachers")
def list_teachers(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute("SELECT id, name, status FROM people.teachers ORDER BY name").fetchall()
    return {"teachers": [{"id": str(row["id"]), "name": row["name"], "status": row["status"]} for row in rows]}


@app.post("/api/v1/teachers", status_code=201)
def create_teacher(body: TeacherIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    teacher_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO people.teachers (id, name) VALUES (%s, %s)",
            (teacher_id, body.name.strip()),
        )
        record(conn, actor, "teacher.create", "teacher", teacher_id)
        conn.commit()
    return {"id": teacher_id, "name": body.name.strip(), "status": "active"}


def _student(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "first_name": row["first_name"],
        "last_name": row["last_name"],
        "status": row["status"],
    }


def _guardian(row: dict[str, Any]) -> dict[str, Any]:
    return {"id": str(row["id"]), "name": row["name"], "phone": row["phone"], "status": row["status"]}
