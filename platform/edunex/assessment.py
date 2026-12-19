"""Attendance and marks. A score is stored once; later changes are new rows."""

import uuid
from datetime import date
from typing import Any, Literal

from fastapi import FastAPI, Request
from pydantic import BaseModel, Field

from edunex.common import connect, install_health, principal, record, require

app = FastAPI(title="assessment", version="1.0.0")
install_health(app, "SELECT 1 FROM assessment.attendance")


class AttendanceIn(BaseModel):
    student_id: str
    class_id: str
    day: date
    status: Literal["present", "absent", "late"]


class MarkIn(BaseModel):
    student_id: str
    class_subject_id: str
    score: float = Field(ge=0, le=100)


@app.get("/api/v1/students/{student_id}/attendance")
def student_attendance(student_id: str, request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, class_id, day, status FROM assessment.attendance
            WHERE student_id = %s ORDER BY day DESC
            """,
            (student_id,),
        ).fetchall()
    return {
        "attendance": [
            {"id": str(row["id"]), "class_id": str(row["class_id"]), "day": row["day"].isoformat(), "status": row["status"]}
            for row in rows
        ]
    }


@app.post("/api/v1/attendance", status_code=201)
def mark_attendance(body: AttendanceIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner", "teacher")
    record_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO assessment.attendance (id, student_id, class_id, day, status)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (record_id, body.student_id, body.class_id, body.day, body.status),
        )
        record(conn, actor, "attendance.record", "attendance", record_id)
        conn.commit()
    return {"id": record_id, "status": body.status}


@app.get("/api/v1/students/{student_id}/marks")
def student_marks(student_id: str, request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, class_subject_id, score, recorded_at FROM assessment.marks
            WHERE student_id = %s ORDER BY recorded_at DESC
            """,
            (student_id,),
        ).fetchall()
    return {
        "marks": [
            {
                "id": str(row["id"]),
                "class_subject_id": str(row["class_subject_id"]),
                "score": float(row["score"]),
                "recorded_at": row["recorded_at"].isoformat(),
            }
            for row in rows
        ]
    }


@app.post("/api/v1/marks", status_code=201)
def add_mark(body: MarkIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "teacher")
    mark_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO assessment.marks (id, student_id, class_subject_id, score)
            VALUES (%s, %s, %s, %s)
            """,
            (mark_id, body.student_id, body.class_subject_id, body.score),
        )
        record(conn, actor, "mark.record", "mark", mark_id)
        conn.commit()
    return {"id": mark_id, "score": body.score}
