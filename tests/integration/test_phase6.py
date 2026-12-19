"""Phase 6 drift and introspection against the test bed."""

import os
from pathlib import Path

import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from qa_mcp.gitwatch.drift import check_drift
from qa_mcp.server import describe_schema, list_containers, list_topics

pytestmark = pytest.mark.integration


async def test_drift_reports_a_deleted_topic(tmp_path: Path) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers="localhost:19092")
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(name="qa.drift.temp", num_partitions=1, replication_factor=1)]
        )
        await admin.delete_topics(["qa.drift.temp"])
    finally:
        await admin.close()
    os.environ["QA_MCP_SANDBOX_ROOTS"] = os.fspath(tmp_path)
    path = tmp_path / "map.yaml"
    path.write_text(
        "schema_version: 1\nservices:\n  ghost:\n"
        "    container: definitely-missing-svc\n"
        "    publishes: [qa.drift.temp]\n"
        "    db: {source: pg_main, tables: [no_such_table]}\n",
        encoding="utf-8",
    )
    result = await check_drift("local", str(path))
    kinds = {item["kind"] for item in result["mismatches"]}
    assert {"container", "topic", "table"} <= kinds


async def test_introspection_sees_the_test_bed() -> None:
    containers = await list_containers("local")
    names = " ".join(item["name"] for item in containers["containers"])
    assert "order-svc" in names
    topics = await list_topics("local", prefix="order.")
    assert any(item["topic"] == "order.created" for item in topics["topics"])
    schema = await describe_schema("local", "pg_main", "orders")
    columns = schema["tables"][0]["columns"]
    assert any(column["column"] == "id" for column in columns)
