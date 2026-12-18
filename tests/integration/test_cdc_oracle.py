"""Oracle → Debezium (LogMiner) → Kafka → `cdc` watcher. Opt-in.

One-time setup (restarts Oracle to enable ARCHIVELOG):
    docker compose -f testbed/docker-compose.yml --profile oracle-cdc up -d --build
    docker compose -f testbed/docker-compose.yml exec -T oracle \
        bash < testbed/oracle/setup-logminer.sh
    ./testbed/seed.sh
Run:  QA_MCP_ORACLE=1 uv run pytest -m oracle
"""

import asyncio
import os
import subprocess
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from qa_mcp.watchers.cdc import CdcWatcher

ROOT = Path(__file__).resolve().parents[2]
CONNECT = "http://localhost:8084"
pytestmark = [
    pytest.mark.integration,
    pytest.mark.oracle,
    pytest.mark.skipif(os.environ.get("QA_MCP_ORACLE") != "1", reason="set QA_MCP_ORACLE=1"),
]


async def test_oracle_insert_reaches_cdc_watcher() -> None:
    import oracledb

    await asyncio.to_thread(
        subprocess.run,
        [
            str(ROOT / "testbed/debezium/register.sh"),
            CONNECT,
            "qa-oracle",
            str(ROOT / "testbed/debezium/oracle-connector.json"),
        ],
        check=True,
        timeout=300,
    )
    watcher = CdcWatcher("ora_cdc", "localhost:19092", prefix="cdc", trace_column="TRACE_ID")
    trace = uuid.uuid4().hex
    try:
        cursor = await watcher.arm(["QA_APP.NOTES"])
        connection = oracledb.connect(
            user="qa_app", password="qa-app-Local-7731", dsn="127.0.0.1:1521/FREEPDB1"
        )
        try:
            with connection.cursor() as cur:
                cur.execute("INSERT INTO notes (body, trace_id) VALUES ('cdc', :t)", t=trace)
            connection.commit()
        finally:
            connection.close()
        deadline = asyncio.get_running_loop().time() + 90
        hits: list[object] = []
        while not hits and asyncio.get_running_loop().time() < deadline:
            events = await watcher.collect(cursor, datetime.now(UTC))
            hits = [event for event in events if event.trace_id == trace]
            await asyncio.sleep(0.5)
        assert hits, "no LogMiner event within 90s"
        event = hits[0]
        assert event.op == "INSERT"
        assert event.entity == "QA_APP.NOTES"
    finally:
        await watcher.close()
