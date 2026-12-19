"""Messages sent to families. Delivery is recorded here; a worker would send them."""

import uuid
from typing import Any, Literal

from fastapi import FastAPI, Request
from pydantic import BaseModel, Field

from edunex.common import connect, install_health, principal, record, require

app = FastAPI(title="messaging", version="1.0.0")
install_health(app, "SELECT 1 FROM messaging.messages")


class MessageIn(BaseModel):
    audience: Literal["all", "guardians", "teachers"]
    body: str = Field(min_length=1, max_length=1000)


@app.get("/api/v1/messages")
def list_messages(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            "SELECT id, audience, body, created_at FROM messaging.messages ORDER BY created_at DESC"
        ).fetchall()
    return {
        "messages": [
            {
                "id": str(row["id"]),
                "audience": row["audience"],
                "body": row["body"],
                "created_at": row["created_at"].isoformat(),
            }
            for row in rows
        ]
    }


@app.post("/api/v1/messages", status_code=201)
def send_message(body: MessageIn, request: Request) -> dict[str, str]:
    actor = principal(request)
    require(actor, "owner")
    message_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO messaging.messages (id, audience, body) VALUES (%s, %s, %s)",
            (message_id, body.audience, body.body.strip()),
        )
        record(conn, actor, "message.send", "message", message_id)
        conn.commit()
    return {"id": message_id, "audience": body.audience, "body": body.body.strip()}
