"""Fees, invoices, and payments. Amounts are integer cents so totals do not drift."""

import uuid
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from edunex.common import connect, install_health, principal, record, require

app = FastAPI(title="billing", version="1.0.0")
install_health(app, "SELECT 1 FROM billing.fees")


class FeeIn(BaseModel):
    year_id: str
    name: str = Field(min_length=2, max_length=80)
    amount_cents: int = Field(ge=0)


class InvoiceIn(BaseModel):
    student_id: str
    fee_id: str


class PaymentIn(BaseModel):
    invoice_id: str
    amount_cents: int = Field(gt=0)
    method: Literal["cash", "transfer", "online"]


@app.get("/api/v1/fees")
def list_fees(request: Request, year_id: str | None = None) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        if year_id:
            rows = conn.execute(
                "SELECT id, year_id, name, amount_cents FROM billing.fees WHERE year_id = %s ORDER BY name",
                (year_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id, year_id, name, amount_cents FROM billing.fees ORDER BY name"
            ).fetchall()
    return {"fees": [_fee(row) for row in rows]}


@app.post("/api/v1/fees", status_code=201)
def create_fee(body: FeeIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "cashier")
    fee_id = str(uuid.uuid4())
    with connect() as conn:
        conn.execute(
            "INSERT INTO billing.fees (id, year_id, name, amount_cents) VALUES (%s, %s, %s, %s)",
            (fee_id, body.year_id, body.name.strip(), body.amount_cents),
        )
        record(conn, actor, "fee.create", "fee", fee_id)
        conn.commit()
    return {"id": fee_id, "year_id": body.year_id, "name": body.name.strip(), "amount_cents": body.amount_cents}


@app.get("/api/v1/invoices")
def list_invoices(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, student_id, fee_id, amount_cents, status
            FROM billing.invoices ORDER BY created_at DESC
            """
        ).fetchall()
    return {"invoices": [_invoice(row) for row in rows]}


@app.post("/api/v1/invoices", status_code=201)
def create_invoice(body: InvoiceIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "cashier")
    with connect() as conn:
        fee = conn.execute(
            "SELECT amount_cents FROM billing.fees WHERE id = %s", (body.fee_id,)
        ).fetchone()
        if fee is None:
            raise HTTPException(status_code=404, detail="fee not found")
        invoice_id = str(uuid.uuid4())
        conn.execute(
            """
            INSERT INTO billing.invoices (id, student_id, fee_id, amount_cents)
            VALUES (%s, %s, %s, %s)
            """,
            (invoice_id, body.student_id, body.fee_id, fee["amount_cents"]),
        )
        record(conn, actor, "invoice.create", "invoice", invoice_id)
        conn.commit()
    return {
        "id": invoice_id,
        "student_id": body.student_id,
        "fee_id": body.fee_id,
        "amount_cents": int(fee["amount_cents"]),
        "status": "open",
    }


@app.get("/api/v1/invoices/{invoice_id}")
def get_invoice(invoice_id: str, request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        row = conn.execute(
            "SELECT id, student_id, fee_id, amount_cents, status FROM billing.invoices WHERE id = %s",
            (invoice_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="invoice not found")
    return _invoice(row)


@app.post("/api/v1/payments", status_code=201)
def take_payment(body: PaymentIn, request: Request) -> dict[str, Any]:
    actor = principal(request)
    require(actor, "owner", "cashier")
    payment_id = str(uuid.uuid4())
    with connect() as conn:
        invoice = conn.execute(
            "SELECT id, amount_cents, status FROM billing.invoices WHERE id = %s",
            (body.invoice_id,),
        ).fetchone()
        if invoice is None:
            raise HTTPException(status_code=404, detail="invoice not found")
        paid = conn.execute(
            "SELECT COALESCE(sum(amount_cents), 0) AS paid FROM billing.payments WHERE invoice_id = %s",
            (body.invoice_id,),
        ).fetchone()
        already = int(paid["paid"]) if paid else 0
        if already + body.amount_cents > int(invoice["amount_cents"]):
            raise HTTPException(status_code=409, detail="payment exceeds the amount due")
        conn.execute(
            """
            INSERT INTO billing.payments (id, invoice_id, amount_cents, method)
            VALUES (%s, %s, %s, %s)
            """,
            (payment_id, body.invoice_id, body.amount_cents, body.method),
        )
        status = "paid" if already + body.amount_cents == int(invoice["amount_cents"]) else "partial"
        conn.execute("UPDATE billing.invoices SET status = %s WHERE id = %s", (status, body.invoice_id))
        record(conn, actor, "payment.receive", "payment", payment_id)
        conn.commit()
    return {"id": payment_id, "invoice_id": body.invoice_id, "amount_cents": body.amount_cents, "status": status}


@app.get("/api/v1/payments")
def list_payments(request: Request) -> dict[str, Any]:
    principal(request)
    with connect() as conn:
        rows = conn.execute(
            """
            SELECT id, invoice_id, amount_cents, method, received_at
            FROM billing.payments ORDER BY received_at DESC
            """
        ).fetchall()
    return {
        "payments": [
            {
                "id": str(row["id"]),
                "invoice_id": str(row["invoice_id"]),
                "amount_cents": row["amount_cents"],
                "method": row["method"],
                "received_at": row["received_at"].isoformat(),
            }
            for row in rows
        ]
    }


def _fee(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "year_id": str(row["year_id"]),
        "name": row["name"],
        "amount_cents": row["amount_cents"],
    }


def _invoice(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "student_id": str(row["student_id"]),
        "fee_id": str(row["fee_id"]),
        "amount_cents": row["amount_cents"],
        "status": row["status"],
    }
