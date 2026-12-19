"""One service owns each database. No handler queries another service's tables."""

from uuid import UUID, uuid4

from pydantic import BaseModel, Field, model_validator

PRICE = 1250
ROUTES = {
    "identity": [],
    "orders": ["issued", "released", "soldout"],
    "inventory": ["placed", "declined", "confirmed"],
    "wallet": ["reserved"],
    "ledger": ["charged"],
    "tickets": ["posted"],
    "mailbox": ["confirmed", "cancelled"],
    "loyalty": ["confirmed"],
    "sales": ["confirmed"],
    "audit": ["*"],
}

COMMON = """
CREATE TABLE IF NOT EXISTS inbox (
    event_id uuid PRIMARY KEY, order_id uuid NOT NULL, subject text NOT NULL,
    trace_id text NOT NULL, attempts int NOT NULL, processed_at timestamptz DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
    event_id uuid PRIMARY KEY, subject text NOT NULL, body jsonb NOT NULL,
    created_at timestamptz DEFAULT now(), published_seq bigint
);
"""
DDL = {
    "identity": """CREATE TABLE IF NOT EXISTS sessions (
        digest text PRIMARY KEY, user_id text NOT NULL, expires timestamptz NOT NULL)""",
    "orders": """CREATE TABLE IF NOT EXISTS orders (
        id uuid PRIMARY KEY, user_id text NOT NULL, qty int NOT NULL CHECK(qty>0),
        cents int NOT NULL CHECK(cents>0), trace_id text NOT NULL,
        state text NOT NULL DEFAULT 'pending', reason text,
        created_at timestamptz DEFAULT now())""",
    "inventory": """
        CREATE TABLE IF NOT EXISTS stock (
            id int PRIMARY KEY, available int CHECK(available BETWEEN 0 AND 5));
        INSERT INTO stock VALUES (1,5) ON CONFLICT DO NOTHING;
        CREATE TABLE IF NOT EXISTS holds (id uuid PRIMARY KEY, qty int, state text)""",
    "wallet": """
        CREATE TABLE IF NOT EXISTS balances (user_id text PRIMARY KEY, cents int CHECK(cents>=0));
        INSERT INTO balances VALUES ('buyer',3750) ON CONFLICT DO NOTHING;
        CREATE TABLE IF NOT EXISTS payments (id uuid PRIMARY KEY, cents int, state text)""",
    "ledger": """CREATE TABLE IF NOT EXISTS postings (
        id uuid, account text, cents int NOT NULL, PRIMARY KEY(id,account))""",
    "tickets": """CREATE TABLE IF NOT EXISTS admissions (
        id uuid, seat int, ticket uuid UNIQUE NOT NULL, PRIMARY KEY(id,seat))""",
    "mailbox": """CREATE TABLE IF NOT EXISTS messages (
        id uuid PRIMARY KEY, recipient text NOT NULL, outcome text NOT NULL)""",
    "loyalty": "CREATE TABLE IF NOT EXISTS rewards (id uuid PRIMARY KEY, user_id text, points int)",
    "sales": "CREATE TABLE IF NOT EXISTS sales (id uuid PRIMARY KEY, qty int, gross int)",
    "audit": """CREATE TABLE IF NOT EXISTS timeline (
        event_id uuid PRIMARY KEY, order_id uuid, parent uuid, subject text, trace_id text,
        recorded_at timestamptz DEFAULT now())""",
}


class Purchase(BaseModel):
    order_id: UUID
    qty: int = Field(ge=1, le=10, strict=True)


class Event(Purchase):
    event_id: UUID
    parent: UUID | None = None
    user_id: str
    trace_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    cents: int
    reason: str | None = None

    @model_validator(mode="after")
    def total(self):
        if self.cents != PRICE * self.qty:
            raise ValueError("inconsistent total")
        return self


async def emit(db, subject, event, reason=None):
    child = event.model_copy(
        update={"parent": event.event_id, "event_id": uuid4(), "reason": reason or event.reason}
    )
    await enqueue(db, subject, child)


async def enqueue(db, subject, event):
    await db.execute(
        "INSERT INTO outbox(event_id,subject,body) VALUES (%s,%s,%s::jsonb)",
        (event.event_id, subject, event.model_dump_json()),
    )


async def handle(db, role, subject, event, attempts):
    """Called inside one transaction, including inbox and outgoing messages."""
    oid, qty, amount = event.order_id, event.qty, event.cents
    first = await db.execute(
        "INSERT INTO inbox(event_id,order_id,subject,trace_id,attempts) VALUES (%s,%s,%s,%s,%s) "
        "ON CONFLICT DO NOTHING",
        (event.event_id, oid, subject, event.trace_id, attempts),
    )
    if not first.rowcount:
        return
    if role == "inventory" and subject == "placed":
        reserved = await db.execute(
            "UPDATE stock SET available=available-%s WHERE id=1 AND available>=%s", (qty, qty)
        )
        if not reserved.rowcount:
            return await emit(db, "soldout", event, "stock")
        await db.execute("INSERT INTO holds VALUES (%s,%s,'reserved')", (oid, qty))
        await emit(db, "reserved", event)
    elif role == "inventory" and subject == "confirmed":
        sold = await db.execute(
            "UPDATE holds SET state='sold' WHERE id=%s AND state='reserved'", (oid,)
        )
        if sold.rowcount != 1:
            raise ValueError("missing reservation")
    elif role == "inventory":
        released = await db.execute(
            "UPDATE holds SET state='released' WHERE id=%s AND state='reserved' RETURNING qty",
            (oid,),
        )
        row = await released.fetchone()
        if not row:
            raise ValueError("no matching reservation")
        await db.execute("UPDATE stock SET available=available+%s WHERE id=1", (row[0],))
        await emit(db, "released", event)
    elif role == "wallet":
        debit = await db.execute(
            "UPDATE balances SET cents=cents-%s WHERE user_id=%s AND cents>=%s",
            (amount, event.user_id, amount),
        )
        state = "charged" if debit.rowcount else "declined"
        await db.execute("INSERT INTO payments VALUES (%s,%s,%s)", (oid, amount, state))
        await emit(db, state, event, None if debit.rowcount else "funds")
    elif role == "ledger":
        await db.execute(
            "INSERT INTO postings VALUES (%s,'buyer',%s),(%s,'merchant',%s)",
            (oid, -amount, oid, amount),
        )
        await emit(db, "posted", event)
    elif role == "tickets":
        await db.execute(
            "INSERT INTO admissions SELECT %s,n,gen_random_uuid() FROM generate_series(1,%s) n",
            (oid, qty),
        )
        await emit(db, "issued", event)
    elif role == "orders":
        state = "confirmed" if subject == "issued" else "cancelled"
        updated = await db.execute(
            "UPDATE orders SET state=%s,reason=%s WHERE id=%s AND state='pending' AND trace_id=%s",
            (state, event.reason, oid, event.trace_id),
        )
        if updated.rowcount != 1:
            raise ValueError("invalid order transition")
        await emit(db, state, event)
    elif role == "mailbox":
        await db.execute("INSERT INTO messages VALUES (%s,%s,%s)", (oid, event.user_id, subject))
    elif role == "loyalty":
        await db.execute(
            "INSERT INTO rewards VALUES (%s,%s,%s)", (oid, event.user_id, amount // 100)
        )
    elif role == "sales":
        await db.execute("INSERT INTO sales VALUES (%s,%s,%s)", (oid, qty, amount))
    elif role == "audit":
        await db.execute(
            "INSERT INTO timeline(event_id,order_id,parent,subject,trace_id) "
            "VALUES (%s,%s,%s,%s,%s)",
            (event.event_id, oid, event.parent, subject, event.trace_id),
        )
