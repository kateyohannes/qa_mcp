"""Read-only, bounded views of containers, topics, tables, and Vault path names."""

import asyncio
from typing import Any

import aiodocker
from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient

from qa_mcp.config.load import load_environment
from qa_mcp.config.models import Environment
from qa_mcp.infra.docker import _find
from qa_mcp.optional import need
from qa_mcp.secrets.resolver import build_vault_client
from qa_mcp.watchers.kafka_meta import topic_partitions

_CAP = 100


async def list_containers(env: str) -> dict[str, Any]:
    environment = load_environment(env)
    _allow(environment)
    del environment
    docker = aiodocker.Docker()
    rows: list[dict[str, str]] = []
    containers: list[Any] = []
    try:
        containers = await docker.containers.list(all=True)
        for container in containers[:_CAP]:
            info = await container.show()
            if not isinstance(info, dict):
                continue
            state = info.get("State") if isinstance(info.get("State"), dict) else {}
            health = state.get("Health") if isinstance(state, dict) else None
            status = "unknown"
            if isinstance(health, dict) and isinstance(health.get("Status"), str):
                status = health["Status"]
            elif isinstance(state, dict) and isinstance(state.get("Status"), str):
                status = state["Status"]
            image = ""
            config = info.get("Config")
            if isinstance(config, dict) and isinstance(config.get("Image"), str):
                image = config["Image"]
            name = str(info.get("Name") or "").lstrip("/")
            rows.append({"name": name, "image": image, "status": status, "health": status})
    finally:
        await docker.close()
    return {"containers": rows, "truncated": len(containers) > _CAP}


async def list_topics(env: str, prefix: str | None = None) -> dict[str, Any]:
    environment = load_environment(env)
    _allow(environment)
    brokers = _kafka(environment)
    consumer = AIOKafkaConsumer(bootstrap_servers=brokers)
    admin = AIOKafkaAdminClient(bootstrap_servers=brokers)
    await consumer.start()
    await admin.start()
    names: list[str] = []
    rows: list[dict[str, Any]] = []
    try:
        known = await topic_partitions(consumer)
        names = sorted(known)
        if prefix:
            names = [name for name in names if name.startswith(prefix)]
        groups = await _groups(admin)
        rows = [
            {
                "topic": name,
                "partitions": len(known[name]),
                "consumer_groups": groups.get(name, [])[:20],
            }
            for name in names[:_CAP]
        ]
    finally:
        await consumer.stop()
        await admin.close()
    return {"topics": rows, "truncated": len(names) > _CAP}


async def describe_schema(env: str, source: str, table: str | None = None) -> dict[str, Any]:
    environment = load_environment(env)
    _allow(environment)
    connection = environment.connections[source]
    if connection.kind == "postgres":
        return await asyncio.to_thread(_postgres_schema, connection.url, table)
    if connection.kind == "mongo":
        return await asyncio.to_thread(_mongo_schema, connection.url, table)
    return {"source": source, "tables": [], "note": f"{connection.kind} catalog is not read here"}


def list_vault_paths(env: str, prefix: str) -> dict[str, Any]:
    """Return Vault path names only. Secret values are never read."""
    environment = load_environment(env)
    _allow(environment)
    mount, _, path = prefix.partition("/")
    client = build_vault_client()
    if client is None:
        vault = _vault_url()
        if vault is None:
            return {"paths": [], "note": "vault is not configured"}
        need("hvac")
        import hvac

        client = hvac.Client(url=vault, token=_token())
    listed = client.secrets.kv.v2.list_secrets(path=path or "", mount_point=mount or "secret")
    keys = listed.get("data", {}).get("keys", [])
    names = [str(item) for item in keys if isinstance(item, str)][:_CAP]
    return {"paths": names, "truncated": len(keys) > _CAP}


def _kafka(environment: Environment) -> str:
    for connection in environment.connections.values():
        if connection.kind == "kafka":
            return connection.url.removeprefix("kafka://")
    raise KeyError("environment has no kafka connection")


def _postgres_schema(url: str, table: str | None) -> dict[str, Any]:
    import psycopg

    query = (
        "SELECT table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'public' AND (%s::text IS NULL OR table_name = %s) "
        "ORDER BY table_name, ordinal_position LIMIT 200"
    )
    tables: dict[str, list[dict[str, str]]] = {}
    with psycopg.connect(url, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(query, (table, table))
            for table_name, column, data_type in cur.fetchall():
                tables.setdefault(str(table_name), []).append(
                    {"column": str(column), "type": str(data_type)}
                )
    return {"tables": [{"name": name, "columns": columns} for name, columns in tables.items()]}


def _mongo_schema(url: str, table: str | None) -> dict[str, Any]:
    from pymongo import MongoClient

    client: Any = MongoClient(url, serverSelectionTimeoutMS=3000)
    try:
        database = client.get_default_database()
        if database is None:
            database = client["audit"]
        names = [table] if table else sorted(database.list_collection_names())[:_CAP]
        tables = []
        for name in names:
            sample = database[name].find_one()
            columns = sorted(str(key) for key in sample) if isinstance(sample, dict) else []
            tables.append({"name": name, "columns": [{"column": column} for column in columns]})
        return {"tables": tables}
    finally:
        client.close()


async def _groups(admin: AIOKafkaAdminClient) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    try:
        listed = await admin.list_consumer_groups()
    except Exception:
        return found
    names: list[str] = []
    for item in listed[:20]:
        group = item[0] if isinstance(item, tuple) else getattr(item, "group_id", None)
        if isinstance(group, str):
            names.append(group)
    for name in names:
        try:
            offsets = await admin.list_consumer_group_offsets(name)
        except Exception:
            continue
        for tp in offsets:
            found.setdefault(tp.topic, [])
            if name not in found[tp.topic]:
                found[tp.topic].append(name)
    return found


def _vault_url() -> str | None:
    import os

    return os.environ.get("VAULT_ADDR")


def _token() -> str | None:
    import os

    return os.environ.get("VAULT_TOKEN")


def _allow(environment: Environment) -> None:
    from qa_mcp.policy import Action, require

    require(environment, Action.INTROSPECT)


async def container_exists(name: str) -> bool:
    docker = aiodocker.Docker()
    try:
        return await _find(docker, name) is not None
    finally:
        await docker.close()
