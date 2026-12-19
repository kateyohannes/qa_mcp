"""Opt-in: owns two disposable containers, never reads a configured application URL."""

import asyncio
import json
import os
import subprocess
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
import yaml

from qa_mcp.server import run_step
from qa_mcp.watchers.hub import close_hub
from qa_mcp.watchers.postgres import _AUDIT_FUNCTION, _AUDIT_SCHEMA, PostgresWatcher

pytestmark = pytest.mark.skipif(
    os.getenv("QA_ISOLATED") != "1", reason="requires disposable Docker services"
)


@contextmanager
def container(port: int, *args: str):
    def docker(*command: str) -> str:
        return subprocess.check_output(["docker", *command], text=True).strip()

    cid = docker("run", "--rm", "-d", "-p", f"127.0.0.1::{port}", *args)
    try:
        yield docker("port", cid, str(port)).split(":")[-1]
    finally:
        docker("rm", "-f", cid)


@pytest.mark.parametrize("logical", [False, True])
async def test_operation(tmp_path: Path, logical: bool) -> None:
    import nats
    from aiohttp import web

    image = "qa-mcp-evidence-pg:local" if logical else "postgres:18-alpine"
    password = uuid.uuid4().hex
    options = ["-c", "output_plugin_libraries=wal2json,pgoutput"] if logical else []
    with (
        container(
            5432, "-e", f"POSTGRES_PASSWORD={password}", image, "-c", "wal_level=logical", *options
        ) as pg,
        container(4222, "nats:2.10-alpine", "-js") as port,
    ):
        url = f"postgresql://postgres:{password}@127.0.0.1:{pg}/postgres"
        broker = f"nats://127.0.0.1:{port}"
        async with asyncio.timeout(40):
            while True:
                try:
                    db = await psycopg.AsyncConnection.connect(url, autocommit=True)
                    break
                except psycopg.OperationalError:
                    await asyncio.sleep(0.2)
        async with db:
            await db.execute("""
                CREATE SCHEMA shop;
                CREATE TABLE shop.orders(id int primary key,trace_id text);
                CREATE TABLE shop.receipts(
                    id int primary key references shop.orders, trace_id text);
                CREATE ROLE writer;
                GRANT USAGE ON SCHEMA shop TO writer;
                GRANT INSERT ON shop.orders TO writer;
            """)
            if logical:
                await db.execute("SELECT pg_create_logical_replication_slot('qa_test','wal2json')")
            else:
                await db.execute(_AUDIT_SCHEMA)
                await db.execute(_AUDIT_FUNCTION)
                for table in ("orders", "receipts"):
                    await db.execute(f"""CREATE TRIGGER observe AFTER INSERT OR UPDATE OR DELETE
                    ON shop.{table} FOR EACH ROW EXECUTE FUNCTION qa_audit.capture()""")
            nc = await nats.connect(broker)
            js = nc.jetstream()
            await js.add_stream(name="ORDERS", subjects=["order.created"])
            sub = await js.pull_subscribe("order.created", durable="billing")

            async def consume() -> None:
                # Force redelivery before committing the receipt.
                (first,) = await sub.fetch(1, timeout=12)
                await first.nak()
                (message,) = await sub.fetch(1, timeout=5)
                assert message.metadata.num_delivered == 2
                row = json.loads(message.data)
                await db.execute(
                    "INSERT INTO shop.receipts VALUES (%s,%s)", (row["id"], row["trace_id"])
                )
                await message.ack_sync()

            async def create(request: web.Request) -> web.Response:
                trace = request.headers["traceparent"].split("-")[1]
                async with db.transaction():
                    await db.execute("SET LOCAL ROLE writer")
                    await db.execute("INSERT INTO shop.orders VALUES (7,%s)", (trace,))
                ack = await js.publish(
                    "order.created", json.dumps({"id": 7, "trace_id": trace}).encode()
                )
                assert ack.stream == "ORDERS"
                return web.json_response({"id": 7, "access_token": "test-only-value"}, status=201)

            app = web.Application()
            app.router.add_post("/orders", create)
            runner = web.AppRunner(app)
            await runner.setup()
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            job = asyncio.create_task(consume())
            try:
                env = tmp_path / "isolated.yaml"
                env.write_text(
                    yaml.safe_dump(
                        {
                            "name": "isolated",
                            "strict_evidence": True,
                            "base_urls": {"shop": f"http://127.0.0.1:{runner.addresses[0][1]}"},
                            "correlation": {"message_fields": ["trace_id"]},
                            "connections": {
                                "pg": {
                                    "kind": "postgres",
                                    "url": url,
                                    "read_only": logical,
                                    "options": {"slot": "qa_test"},
                                },
                                "bus": {"kind": "nats", "url": broker},
                            },
                        }
                    )
                )
                checks = {
                    "status": 201,
                    "json": {"$.id": 7},
                    "db": [
                        {
                            "source": "pg",
                            "table": f"shop.{table}",
                            "op": "INSERT",
                            "count": 1,
                            "match": {"id": 7},
                        }
                        for table in ("orders", "receipts")
                    ],
                    "nats": [
                        {
                            "subject": "order.created",
                            "stream": "ORDERS",
                            "consumed_by": "billing",
                            "match": {"id": 7},
                        }
                    ],
                    "probe": [
                        {
                            "name": "business",
                            "stage": "business",
                            "connection": "pg",
                            "sql": "SELECT id FROM shop.receipts WHERE id=7",
                            "rows": 1,
                            "expect": {"id": 7},
                        },
                        {
                            "name": "final",
                            "connection": "pg",
                            "rows": 1,
                            "sql": "SELECT id FROM shop.orders JOIN shop.receipts "
                            "USING (id,trace_id) WHERE id=7",
                        },
                    ],
                }
                result = await run_step(
                    str(env),
                    yaml.safe_dump({"name": "create", "call": "POST /orders", "expect": checks}),
                )
                assert result["ok"], json.dumps(result, indent=2)
                await job
                assert "test-only-value" not in str(result)
                assert result["steps"][0]["stages"] == dict.fromkeys(
                    ("api", "database", "publish", "consume", "business", "final"), "PASS"
                )
                await close_hub()
                if logical:
                    row = await (
                        await db.execute(
                            "SELECT active FROM pg_replication_slots WHERE slot_name='qa_test'"
                        )
                    ).fetchone()
                    assert row == (False,)
                    assert await (
                        await db.execute("SELECT to_regnamespace('qa_audit')")
                    ).fetchone() == (None,)
                else:
                    audit = PostgresWatcher("pg", url, install_triggers=True)
                    cursor = await audit.arm(["shop.orders"])
                    await db.execute("ALTER TABLE qa_audit.changes ADD CHECK(false) NOT VALID")
                    await db.execute("INSERT INTO shop.orders VALUES (8,'audit-fault')")
                    with pytest.raises(RuntimeError, match="audit write failed"):
                        await audit.collect(cursor, datetime.now(UTC))
                    assert await (
                        await db.execute("SELECT id FROM shop.orders WHERE id=8")
                    ).fetchone() == (8,)
            finally:
                job.cancel()
                await asyncio.gather(job, return_exceptions=True)
                await close_hub()
                await runner.cleanup()
                await nc.close()
