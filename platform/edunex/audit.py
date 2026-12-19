"""Who changed what. Other services insert a row in the same database transaction."""

from typing import Any

from fastapi import FastAPI, Request

from edunex.common import connect, install_health, principal, require

app = FastAPI(title="audit", version="1.0.0")
install_health(app, "SELECT 1 FROM audit.entries")


@app.get("/api/v1/audit-entries")
def entries(request: Request, limit: int = 50) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    bounded = min(max(limit, 1), 200)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, actor, action, entity, entity_id, at
            FROM audit.entries
            ORDER BY id DESC
            LIMIT %s
            """,
            (bounded,),
        ).fetchall()
    return {
        "entries": [
            {
                "id": row["id"],
                "actor": str(row["actor"]) if row["actor"] else None,
                "action": row["action"],
                "entity": row["entity"],
                "entity_id": row["entity_id"],
                "at": row["at"].isoformat(),
            }
            for row in rows
        ]
    }


@app.get("/api/v1/system")
def system(request: Request) -> dict[str, Any]:
    principal(request)
    return {"name": "edunex", "version": "1.0.0"}


@app.get("/api/v1/system/backups")
def backups(request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner")
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, status, created_at FROM audit.backups ORDER BY created_at DESC"
        ).fetchall()
    return {
        "backups": [
            {"id": str(row["id"]), "status": row["status"], "created_at": row["created_at"].isoformat()}
            for row in rows
        ]
    }
