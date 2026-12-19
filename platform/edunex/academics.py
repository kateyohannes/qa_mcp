"""Years, grades, classes, and subjects."""

import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from edunex.common import connect, install_health, principal, record, require

app = FastAPI(title="academics", version="1.0.0")
install_health(app, "SELECT 1 FROM academics.years")


class YearIn(BaseModel):
    name: str = Field(min_length=4, max_length=20)


class GradeIn(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    sequence: int = Field(ge=1, le=20)


class SubjectIn(BaseModel):
    name: str = Field(min_length=2, max_length=80)


class ClassIn(BaseModel):
    year_id: str
    grade_id: str
    branch_id: str
    name: str = Field(min_length=1, max_length=40)


@app.get("/api/v1/academic-years")
def list_years(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute("SELECT id, name, status FROM academics.years ORDER BY name").fetchall()
    return {"academic_years": [_year(row) for row in rows]}


@app.post("/api/v1/academic-years", status_code=201)
def create_year(body: YearIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    year_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO academics.years (id, name) VALUES (%s, %s)",
            (year_id, body.name.strip()),
        )
        record(conn, actor, "year.create", "academic_year", year_id)
        conn.commit()
    return {"id": year_id, "name": body.name.strip(), "status": "planned"}


@app.post("/api/v1/academic-years/{year_id}/activate")
def activate_year(year_id: str, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    with connect() as conn:
        conn.execute("UPDATE academics.years SET status = 'closed' WHERE status = 'active'")
        row = conn.execute(
            "UPDATE academics.years SET status = 'active' WHERE id = %s RETURNING id",
            (year_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="academic year not found")
        record(conn, actor, "year.activate", "academic_year", year_id)
        conn.commit()
    return {"id": year_id, "status": "active"}


@app.get("/api/v1/grades")
def list_grades(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, name, sequence FROM academics.grades ORDER BY sequence"
        ).fetchall()
    return {"grades": [{"id": str(row["id"]), "name": row["name"], "sequence": row["sequence"]} for row in rows]}


@app.post("/api/v1/grades", status_code=201)
def create_grade(body: GradeIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    grade_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO academics.grades (id, name, sequence) VALUES (%s, %s, %s)",
            (grade_id, body.name.strip(), body.sequence),
        )
        record(conn, actor, "grade.create", "grade", grade_id)
        conn.commit()
    return {"id": grade_id, "name": body.name.strip(), "sequence": body.sequence}


@app.get("/api/v1/subjects")
def list_subjects(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute("SELECT id, name FROM academics.subjects ORDER BY name").fetchall()
    return {"subjects": [{"id": str(row["id"]), "name": row["name"]} for row in rows]}


@app.post("/api/v1/subjects", status_code=201)
def create_subject(body: SubjectIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    subject_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO academics.subjects (id, name) VALUES (%s, %s)",
            (subject_id, body.name.strip()),
        )
        record(conn, actor, "subject.create", "subject", subject_id)
        conn.commit()
    return {"id": subject_id, "name": body.name.strip()}


@app.get("/api/v1/classes")
def list_classes(request: Request, year_id: str | None = None) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        if year_id:
            rows = conn.execute(
                "SELECT id, year_id, grade_id, branch_id, name FROM academics.classes WHERE year_id = %s ORDER BY name",
                (year_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id, year_id, grade_id, branch_id, name FROM academics.classes ORDER BY name"
            ).fetchall()
    return {"classes": [_class(row) for row in rows]}


@app.post("/api/v1/classes", status_code=201)
def create_class(body: ClassIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    class_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO academics.classes (id, year_id, grade_id, branch_id, name)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (class_id, body.year_id, body.grade_id, body.branch_id, body.name.strip()),
        )
        record(conn, actor, "class.create", "class", class_id)
        conn.commit()
    return {
        "id": class_id,
        "year_id": body.year_id,
        "grade_id": body.grade_id,
        "branch_id": body.branch_id,
        "name": body.name.strip(),
    }


def _year(row: dict[str, Any]) -> dict[str, Any]:
    return {"id": str(row["id"]), "name": row["name"], "status": row["status"]}


def _class(row: dict[str, Any]) -> dict[str, str]:
    return {
        "id": str(row["id"]),
        "year_id": str(row["year_id"]),
        "grade_id": str(row["grade_id"]),
        "branch_id": str(row["branch_id"]),
        "name": row["name"],
    }
