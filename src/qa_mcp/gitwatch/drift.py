"""Check that the service map still matches the target environment."""

import asyncio
from typing import Any

import yaml
from aiokafka import AIOKafkaConsumer

from qa_mcp.config.load import load_environment
from qa_mcp.config.models import Environment, ServiceMap
from qa_mcp.discovery.introspect import container_exists
from qa_mcp.paths import resolve_allowed


async def check_drift(env: str, map_path: str | None = None) -> dict[str, Any]:
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.INTROSPECT)
    path = resolve_allowed(map_path or "examples/service-map.yaml", "examples")
    service_map = ServiceMap.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
    mismatches: list[dict[str, str]] = []
    for name, entry in service_map.services.items():
        if entry.container and not await container_exists(entry.container):
            mismatches.append(
                {
                    "kind": "container",
                    "name": entry.container,
                    "detail": f"{name} container is missing",
                }
            )
        source = entry.db.get("source") if isinstance(entry.db, dict) else None
        tables = entry.db.get("tables") if isinstance(entry.db, dict) else None
        if isinstance(source, str) and isinstance(tables, list):
            mismatches.extend(await _tables(env, source, [str(item) for item in tables]))
    topics = sorted(
        {
            topic
            for entry in service_map.services.values()
            for topic in [*entry.publishes, *entry.consumes]
        }
    )
    if topics:
        mismatches.extend(await _topics(environment_brokers(environment), topics))
    if any(item.kind == "vault" for item in environment.connections.values()):
        mismatches.extend(await asyncio.to_thread(_vault_refs, service_map))
    return {"ok": not mismatches, "mismatches": mismatches[:50]}


def _vault_refs(service_map: ServiceMap) -> list[dict[str, str]]:
    """Path names only. A missing Vault client becomes one mismatch, never a secret value."""
    from qa_mcp.secrets.resolver import build_vault_client

    refs = [
        ref
        for entry in service_map.services.values()
        for ref in entry.secrets.values()
        if ref.startswith("vault:")
    ]
    if not refs:
        return []
    client = build_vault_client()
    if client is None:
        return [{"kind": "vault", "name": "vault", "detail": "vault is not configured"}]
    missing: list[dict[str, str]] = []
    for ref in refs:
        path_part, _, _key = ref.removeprefix("vault:").partition("#")
        mount, _, path = path_part.partition("/")
        parent, _, leaf = path.rpartition("/")
        try:
            listed = client.secrets.kv.v2.list_secrets(path=parent, mount_point=mount or "secret")
        except Exception as exc:
            return [{"kind": "vault", "name": mount, "detail": f"vault unavailable: {exc}"}]
        keys = listed.get("data", {}).get("keys", [])
        names = {str(item).rstrip("/") for item in keys if isinstance(item, str)}
        if leaf not in names:
            missing.append({"kind": "vault", "name": path_part, "detail": "vault path is missing"})
    return missing


def environment_brokers(environment: Environment) -> str | None:
    for connection in environment.connections.values():
        if connection.kind == "kafka":
            return str(connection.url).removeprefix("kafka://")
    return None


async def _topics(brokers: str | None, topics: list[str]) -> list[dict[str, str]]:
    if brokers is None:
        return [
            {"kind": "topic", "name": topic, "detail": "no kafka connection"} for topic in topics
        ]
    consumer = AIOKafkaConsumer(bootstrap_servers=brokers)
    try:
        await consumer.start()
        live = set(await consumer.topics())
    except Exception as exc:
        return [{"kind": "topic", "name": "*", "detail": f"kafka unavailable: {exc}"}]
    finally:
        await consumer.stop()
    return [
        {"kind": "topic", "name": topic, "detail": "topic is missing"}
        for topic in topics
        if topic not in live
    ]


async def _tables(env: str, source: str, tables: list[str]) -> list[dict[str, str]]:
    from qa_mcp.discovery.introspect import describe_schema

    try:
        described = await describe_schema(env, source)
    except Exception as exc:
        return [{"kind": "table", "name": source, "detail": f"schema unavailable: {exc}"}]
    present = {
        str(item.get("name")) for item in described.get("tables", []) if isinstance(item, dict)
    }
    return [
        {"kind": "table", "name": table, "detail": f"table {table} is missing from {source}"}
        for table in tables
        if table not in present
    ]
