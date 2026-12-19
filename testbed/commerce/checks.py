"""Business contracts, independent broker observations and controlled failure cases."""

import asyncio
import json
from uuid import uuid4

import nats
import psycopg
from domain import ROUTES
from psycopg.rows import dict_row

AUTH = {"Authorization": "Bearer {{ token }}"}
LOGIN = {
    "name": "login",
    "call": "POST /sessions",
    "service": "identity",
    "body": {"api_key": "{{ secret('customer') }}"},
    "extract": {"token": "$.token"},
    "expect": {"status": 201},
}
LOGOUT = {
    "name": "logout",
    "call": "DELETE /sessions",
    "service": "identity",
    "headers": AUTH,
    "expect": {"status": 204},
}
PATHS = {
    "paid": ["placed", "reserved", "charged", "posted", "issued", "confirmed"],
    "funds": ["placed", "reserved", "declined", "released", "cancelled"],
    "stock": ["placed", "soldout", "cancelled"],
}


def sql(db, table, oid, *, rows=1, stage="final", column="id", select="*", **fields):
    return {
        "name": table,
        "connection": db,
        "stage": stage,
        "sql": f"SELECT {select} FROM {table} WHERE {column}=%(id)s",
        "params": {"id": oid},
        "expect": fields,
        "rows": rows,
        "within": "1s" if not rows else "4s",
    }


def post(oid, qty, code=202):
    return {
        "name": "checkout",
        "service": "orders",
        "call": "POST /orders",
        "headers": AUTH,
        "body": {"order_id": oid, "qty": qty},
        "expect": {"status": code},
    }


def verify(oid, qty, outcome):
    paid = outcome == "paid"
    state = "confirmed" if paid else "cancelled"
    subjects = PATHS[outcome]
    cents = 1250 * qty
    events = []
    for subject in subjects:
        for role, routes in ROUTES.items():
            if subject in routes or "*" in routes:
                events.append(
                    {
                        "subject": "ticket." + subject,
                        "stream": "TICKETS",
                        "consumed_by": role + "_" + subject if role != "audit" else "audit_all",
                        "within": "8s",
                        "match": {"order_id": oid, "qty": qty, "cents": cents, "user_id": "buyer"},
                    }
                )
    checks = [
        sql("orders", "orders", oid, state=state, cents=cents, qty=qty),
        sql("mailbox", "messages", oid, outcome=state, recipient="buyer", stage="business"),
        sql("audit", "timeline", oid, column="order_id", rows=len(subjects)),
    ]
    if outcome != "stock":
        checks.extend(
            [
                sql("inventory", "holds", oid, state="sold" if paid else "released", qty=qty),
                sql(
                    "wallet", "payments", oid, state="charged" if paid else "declined", cents=cents
                ),
            ]
        )
    else:
        checks.extend(
            [sql("inventory", "holds", oid, rows=0), sql("wallet", "payments", oid, rows=0)]
        )
    if paid:
        checks.extend(
            [
                sql(
                    "ledger",
                    "postings",
                    oid,
                    select="count(*) AS entries,sum(cents) AS net,max(cents) AS credit",
                    entries=2,
                    net=0,
                    credit=cents,
                ),
                sql("tickets", "admissions", oid, rows=qty),
                sql("loyalty", "rewards", oid, points=cents // 100),
                sql("sales", "sales", oid, gross=cents, qty=qty),
            ]
        )
    else:
        checks.extend(
            sql(db, table, oid, rows=0)
            for db, table in [
                ("tickets", "admissions"),
                ("ledger", "postings"),
                ("sales", "sales"),
                ("loyalty", "rewards"),
            ]
        )
    step = post(oid, qty)
    step["expect"].update(
        {
            "required_stages": ["api", "database", "publish", "consume", "business", "final"],
            "json": {"$.order_id": oid, "$.cents": cents, "$.created": True},
            "db": [
                {
                    "source": "orders",
                    "table": "public.orders",
                    "op": op,
                    "match": {"id": oid, "state": status},
                    "count": 1,
                }
                for op, status in (("INSERT", "pending"), ("UPDATE", state))
            ],
            "nats": events,
            "probe": checks,
        }
    )
    return step


def read(oid, expected, probes):
    return {
        "name": "read_back",
        "call": f"GET /orders/{oid}",
        "service": "orders",
        "headers": AUTH,
        "expect": {"status": 200, "json": {"$.state": expected}, "probe": probes},
    }


async def rows(lab, db, query, *args):
    async with await psycopg.AsyncConnection.connect(lab.dbs[db], row_factory=dict_row) as conn:
        return await (await conn.execute(query, args)).fetchall()


async def evidence(lab, js, oid, outcome):
    """Cross-check the complete causal chain against stored broker messages and inboxes."""
    info = await js.stream_info("TICKETS")
    chain = []
    parent = None
    for seq in range(1, info.state.last_seq + 1):
        msg = await js.get_msg("TICKETS", seq=seq)
        event = json.loads(msg.data)
        if event["order_id"] != oid:
            continue
        subject = msg.subject.split(".")[1]
        assert event["parent"] == parent
        parent = event["event_id"]
        producer = {
            "placed": "orders",
            "reserved": "inventory",
            "soldout": "inventory",
            "declined": "wallet",
            "charged": "wallet",
            "released": "inventory",
            "posted": "ledger",
            "issued": "tickets",
            "confirmed": "orders",
            "cancelled": "orders",
        }[subject]
        published = await rows(
            lab, producer, "SELECT published_seq,body,subject FROM outbox WHERE event_id=%s", parent
        )
        assert published == [{"published_seq": seq, "body": event, "subject": subject}]
        acks = {}
        for role, routes in ROUTES.items():
            if subject not in routes and "*" not in routes:
                continue
            durable = "audit_all" if role == "audit" else f"{role}_{subject}"
            ci = await js.consumer_info("TICKETS", durable)
            receipt = await rows(
                lab, role, "SELECT trace_id,attempts FROM inbox WHERE event_id=%s", parent
            )
            assert len(receipt) == 1 and receipt[0]["trace_id"] == event["trace_id"]
            assert ci.ack_floor.stream_seq >= seq
            acks[durable] = {"floor": ci.ack_floor.stream_seq, "attempts": receipt[0]["attempts"]}
        chain.append(
            {"seq": seq, "publisher": producer, "subject": subject, "acks": acks, "event": event}
        )
    assert [m["subject"] for m in chain] == PATHS[outcome]
    assert len({m["event"]["trace_id"] for m in chain}) == 1
    lab.report.setdefault("chains", {})[oid] = chain
    return chain


async def exercise(lab):
    nc = await nats.connect(lab.bus)
    try:
        await workflows(lab, nc.jetstream())
    finally:
        await nc.close()


async def workflows(lab, js):
    ids = [str(uuid4()) for _ in range(5)]
    paid, low, empty, recover, race = ids
    bad = post(paid, 1, 401)
    bad.pop("headers")
    invalid = post(paid, 0, 422)
    invalid["expect"]["probe"] = [sql("orders", "orders", paid, rows=0)]
    await lab.run(
        "access_and_validation",
        [
            bad,
            LOGIN,
            invalid,
            LOGOUT,
            {
                "name": "revoked",
                "call": "GET /me",
                "headers": AUTH,
                "service": "identity",
                "expect": {
                    "status": 401,
                    "probe": [
                        {
                            "name": "sessions",
                            "connection": "identity",
                            "sql": "SELECT count(*) AS active FROM sessions",
                            "expect": {"active": 0},
                        }
                    ],
                },
            },
        ],
    )
    for oid, qty, outcome in [(paid, 1, "paid"), (low, 4, "funds"), (empty, 6, "stock")]:
        result = await lab.run(outcome, [LOGIN, verify(oid, qty, outcome), LOGOUT])
        chain = await evidence(lab, js, oid, outcome)
        assert chain[0]["event"]["trace_id"] == result["steps"][1]["trace_id"]
    saved = lab.report["chains"][paid][0]["event"]
    duplicate = await js.publish("ticket.placed", json.dumps(saved).encode())
    async with asyncio.timeout(6):
        for name in ("audit_all", "inventory_placed"):
            while (await js.consumer_info("TICKETS", name)).ack_floor.stream_seq < duplicate.seq:  # noqa: ASYNC110
                await asyncio.sleep(0.1)
    lab.report["replayed_seq"] = duplicate.seq
    replay = post(paid, 1, 200)
    replay["name"] = "replay"
    replay["expect"]["json"] = {"$.created": False}
    replay["expect"]["db"] = [{"source": "orders", "table": "orders", "op": "INSERT", "count": 0}]
    await lab.run(
        "duplicate_delivery_and_request",
        [
            LOGIN,
            replay,
            post(paid, 2, 409),
            read(
                paid,
                "confirmed",
                [
                    sql("wallet", "payments", paid, cents=1250),
                    sql("tickets", "admissions", paid),
                    sql("inventory", "holds", paid, state="sold"),
                    sql(
                        "inventory", "inbox", saved["event_id"], column="event_id", subject="placed"
                    ),
                ],
            ),
            LOGOUT,
        ],
    )

    # Stop only the wallet container created for this run; prove pending state before recovery.
    lab.compose("stop", "-t", "2", "wallet")
    try:
        pending = post(recover, 1)
        pending["expect"]["probe"] = [
            sql("inventory", "holds", recover, state="reserved"),
            sql("orders", "orders", recover, state="pending"),
            sql("wallet", "payments", recover, rows=0),
        ]
        await lab.run("wallet_down", [LOGIN, pending, LOGOUT])
    finally:
        lab.compose("start", "wallet")
    checks = verify(recover, 1, "paid")["expect"]["probe"]
    await lab.run(
        "wallet_recovery",
        [
            LOGIN,
            {
                "name": "wait",
                "service": "orders",
                "call": "GET /ready",
                "expect": {"status": 200, "probe": checks},
            },
            read(recover, "confirmed", []),
            LOGOUT,
        ],
    )
    await evidence(lab, js, recover, "paid")

    # Two distinct concurrent MCP calls using the same business idempotency key.
    async def attempt(i):
        request = post(race, 1, [200, 202])
        return await lab.run(f"concurrent_{i}", [LOGIN, request, LOGOUT])

    attempts = await asyncio.gather(attempt(1), attempt(2))
    assert sorted(a["steps"][1]["status"] for a in attempts) == [200, 202]
    await lab.run(
        "reconcile",
        [
            LOGIN,
            {
                "name": "join",
                "service": "orders",
                "call": "GET /ready",
                "expect": {
                    "status": 200,
                    "probe": verify(race, 1, "paid")["expect"]["probe"]
                    + [
                        {
                            "name": "wallet",
                            "connection": "wallet",
                            "sql": "SELECT cents FROM balances",
                            "expect": {"cents": 0},
                        },
                        {
                            "name": "remaining",
                            "connection": "inventory",
                            "sql": "SELECT available FROM stock",
                            "expect": {"available": 2},
                        },
                        {
                            "name": "net",
                            "connection": "ledger",
                            "sql": "SELECT count(*) AS entries,sum(cents) AS net FROM postings",
                            "expect": {"entries": 6, "net": 0},
                        },
                    ],
                },
            },
            read(race, "confirmed", []),
            LOGOUT,
        ],
    )
    await evidence(lab, js, race, "paid")
    await dead_letter(lab, js, saved)
    await snapshot(lab)
    # Negative controls are expected to be non-passing, never counted as business passes.
    wrong = read(paid, "confirmed", [sql("wallet", "payments", paid, cents=1250)])
    wrong["expect"]["probe"][0]["within"] = "0.4s"

    # Exercise a real stored defect while the API still returns confirmed/200.
    # Only the fixture owner in the disposable Compose project can seed/restore it.
    async def change_amount(old, new):
        async with await psycopg.AsyncConnection.connect(
            lab.dbs["wallet"], user="wallet", password=lab.env["PW_wallet"]
        ) as db:
            result = await db.execute(
                "UPDATE payments SET cents=%s WHERE id=%s AND cents=%s", (new, paid, old)
            )
            assert result.rowcount == 1

    await change_amount(1250, 999)
    try:
        mismatch = await lab.run("wrong_amount", [LOGIN, wrong], "FAIL")
    finally:
        await change_amount(999, 1250)
    assert mismatch["steps"][1]["failures"] == [
        {"kind": "effect", "detail": "probe payments not met"}
    ]
    await lab.run("restored_amount", [LOGIN, wrong, LOGOUT])
    incomplete = read(paid, "confirmed", [])
    incomplete["expect"]["required_stages"] = ["api", "final"]
    await lab.run("missing_final", [LOGIN, incomplete], "NOT_VERIFIED")
    await snapshot(lab)


async def dead_letter(lab, js, original):
    """A decline for a nonexistent hold must never credit stock or generate a refund."""
    assert (await js.stream_info("DEAD")).state.messages == 0
    orphan = {
        **original,
        "order_id": str(uuid4()),
        "event_id": str(uuid4()),
        "trace_id": uuid4().hex,
        "reason": "funds",
        "parent": str(uuid4()),
    }
    ack = await js.publish("ticket.declined", json.dumps(orphan).encode())
    async with asyncio.timeout(12):
        while True:
            if (await js.stream_info("DEAD")).state.messages:
                break
            await asyncio.sleep(0.15)
    msg = await js.get_msg("DEAD", seq=1)
    fault = json.loads(msg.data)
    assert msg.subject == "dead.inventory" and fault == {
        "subject": "ticket.declined",
        "seq": ack.seq,
        "error": "ValueError",
        "attempts": 4,
    }
    lab.report["dead_letter"] = {"destination": msg.subject, **fault}
    await lab.run(
        "poison_rollback",
        [
            {
                "name": "verify_rollback",
                "call": "GET /ready",
                "service": "orders",
                "expect": {
                    "status": 200,
                    "probe": [
                        sql("inventory", "inbox", orphan["event_id"], column="event_id", rows=0),
                        sql("inventory", "holds", orphan["order_id"], rows=0),
                        {
                            "name": "no_credit",
                            "connection": "inventory",
                            "sql": "SELECT available FROM stock",
                            "rows": 1,
                            "expect": {"available": 2},
                        },
                    ],
                },
            }
        ],
    )


async def snapshot(lab):
    queries = {
        "orders": "SELECT state,count(*)::int AS n FROM orders GROUP BY state ORDER BY state",
        "inventory": "SELECT available FROM stock",
        "wallet": "SELECT cents FROM balances",
        "ledger": "SELECT count(*) AS n,sum(cents) AS net,"
        "sum(cents) FILTER(WHERE cents>0) AS credit FROM postings",
        "tickets": "SELECT count(*) AS n FROM admissions",
        "sales": "SELECT sum(gross) AS gross FROM sales",
        "loyalty": "SELECT sum(points) AS points FROM rewards",
        "mailbox": "SELECT count(*) AS n FROM messages",
        "identity": "SELECT count(*) AS n FROM sessions",
        "audit": "SELECT count(*) AS n FROM timeline",
    }
    actual = {role: await rows(lab, role, query) for role, query in queries.items()}
    lab.report["snapshot"] = actual
    assert actual == {
        "orders": [{"state": "cancelled", "n": 2}, {"state": "confirmed", "n": 3}],
        "inventory": [{"available": 2}],
        "wallet": [{"cents": 0}],
        "ledger": [{"n": 6, "net": 0, "credit": 3750}],
        "tickets": [{"n": 3}],
        "sales": [{"gross": 3750}],
        "loyalty": [{"points": 36}],
        "mailbox": [{"n": 5}],
        "identity": [{"n": 0}],
        "audit": [{"n": 27}],
    }
