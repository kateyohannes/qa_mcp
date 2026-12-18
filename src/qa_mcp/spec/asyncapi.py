"""Load an AsyncAPI 2 document and check Kafka payloads against its channel schemas."""

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import yaml
from jsonschema import Draft7Validator
from jsonschema.exceptions import SchemaError

CHANNEL_SCHEMAS: dict[str, dict[str, Any]] = {}
# service -> {"publishes": [...], "consumes": [...]} from the last load_asyncapi call.
ROLES: dict[str, dict[str, list[str]]] = {}


def load_asyncapi(service: str, source: str) -> dict[str, Any]:
    """Read channels, payload schemas, and publish/subscribe roles. Registers schemas."""
    from qa_mcp.paths import allow_spec_source

    allow_spec_source(source)
    document = _read(source)
    if not isinstance(document, dict):
        raise ValueError("asyncapi document must be a mapping")
    channels = document.get("channels")
    if not isinstance(channels, dict):
        raise ValueError("asyncapi document has no channels")
    publishes: list[str] = []
    consumes: list[str] = []
    described: list[dict[str, Any]] = []
    for name, channel in channels.items():
        if not isinstance(channel, dict):
            continue
        topic = str(name)
        roles = _roles(channel)
        if "publish" in roles:
            publishes.append(topic)
        if "subscribe" in roles:
            consumes.append(topic)
        schema = _payload_schema(channel)
        if schema is not None:
            CHANNEL_SCHEMAS[topic] = schema
        described.append({"topic": topic, "roles": roles, "has_schema": schema is not None})
    ROLES[service] = {"publishes": publishes, "consumes": consumes}
    return {
        "service": service,
        "channels": described[:200],
        "publishes": publishes,
        "consumes": consumes,
    }


def payload_matches(topic: str, payload: object) -> bool:
    schema = CHANNEL_SCHEMAS.get(topic)
    if schema is None or not isinstance(payload, dict):
        return False
    try:
        Draft7Validator(schema).validate(payload)
    except SchemaError:
        return False
    except Exception:
        return False
    return True


def _read(source: str) -> object:
    parsed = urlparse(source)
    if parsed.scheme in {"http", "https"}:
        response = httpx.get(source, timeout=10)
        response.raise_for_status()
        return response.json()
    text = Path(source).read_text(encoding="utf-8")
    if source.endswith(".json"):
        loaded = json.loads(text)
        return loaded
    return yaml.safe_load(text)


def _roles(channel: dict[str, Any]) -> list[str]:
    roles: list[str] = []
    for name in ("publish", "subscribe"):
        if isinstance(channel.get(name), dict):
            roles.append(name)
    return roles


def _payload_schema(channel: dict[str, Any]) -> dict[str, Any] | None:
    for role in ("publish", "subscribe"):
        operation = channel.get(role)
        if not isinstance(operation, dict):
            continue
        message = operation.get("message")
        if isinstance(message, dict) and isinstance(message.get("payload"), dict):
            payload = message["payload"]
            return {str(key): value for key, value in payload.items()}
    return None
