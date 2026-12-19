"""Breaking-change checks for OpenAPI and AsyncAPI. No oasdiff binary."""

from typing import Any

import yaml


def _payload(channel: dict[str, Any]) -> dict[str, Any]:
    publish = channel.get("publish") or channel.get("subscribe") or {}
    message = publish.get("message") or {}
    payload = message.get("payload") or {}
    return payload if isinstance(payload, dict) else {}


def _required(schema: dict[str, Any]) -> set[str]:
    required = schema.get("required") or []
    if not isinstance(required, list):
        return set()
    return {str(item) for item in required}


def asyncapi_breaking(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """BACKWARD: a consumer breaks when a required field or channel disappears."""
    findings: list[str] = []
    old_channels = old.get("channels") or {}
    new_channels = new.get("channels") or {}
    if not isinstance(old_channels, dict) or not isinstance(new_channels, dict):
        return findings
    for name, channel in old_channels.items():
        if name not in new_channels:
            findings.append(f"removed channel {name}")
            continue
        if not isinstance(channel, dict):
            continue
        current = new_channels[name]
        if not isinstance(current, dict):
            findings.append(f"{name} payload is no longer an object")
            continue
        removed = _required(_payload(channel)) - _required(_payload(current))
        findings.extend(f"{name} removed required field {field}" for field in sorted(removed))
    return findings


def openapi_breaking(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    findings: list[str] = []
    old_paths = old.get("paths") or {}
    new_paths = new.get("paths") or {}
    if not isinstance(old_paths, dict) or not isinstance(new_paths, dict):
        return findings
    for path, methods in old_paths.items():
        if path not in new_paths:
            findings.append(f"removed path {path}")
            continue
        if not isinstance(methods, dict) or not isinstance(new_paths[path], dict):
            continue
        for method, operation in methods.items():
            if method not in new_paths[path]:
                findings.append(f"removed {method.upper()} {path}")
                continue
            if not isinstance(operation, dict):
                continue
            current = new_paths[path][method]
            if not isinstance(current, dict):
                continue
            old_body = _request_required(operation)
            new_body = _request_required(current)
            added = new_body - old_body
            findings.extend(
                f"{method.upper()} {path} added required request field {field}"
                for field in sorted(added)
            )
    return findings


def _request_required(operation: dict[str, Any]) -> set[str]:
    body = operation.get("requestBody") or {}
    if not isinstance(body, dict):
        return set()
    content = body.get("content") or {}
    if not isinstance(content, dict):
        return set()
    json_body = content.get("application/json") or {}
    if not isinstance(json_body, dict):
        return set()
    schema = json_body.get("schema") or {}
    return _required(schema if isinstance(schema, dict) else {})


def pact_breaking(pact: dict[str, Any], provider: dict[str, Any]) -> list[str]:
    """A consumer interaction breaks when the provider OpenAPI has no such operation."""
    paths = provider.get("paths") or {}
    interactions = pact.get("interactions") or []
    if not isinstance(paths, dict) or not isinstance(interactions, list):
        return ["pact or provider document is not an object"]
    findings: list[str] = []
    for item in interactions:
        if not isinstance(item, dict):
            continue
        request = item.get("request") or {}
        if not isinstance(request, dict):
            continue
        method = str(request.get("method") or "GET").lower()
        path = str(request.get("path") or "")
        operation = paths.get(path)
        if not isinstance(operation, dict) or method not in operation:
            findings.append(f"{method.upper()} {path} missing on provider")
    return findings


def consumers_of(channel: str, service_map: dict[str, Any]) -> list[str]:
    services = service_map.get("services") or {}
    if not isinstance(services, dict):
        return []
    names: list[str] = []
    for name, entry in services.items():
        if isinstance(entry, dict) and channel in (entry.get("consumes") or []):
            names.append(str(name))
    return names


def check_contracts(
    old_text: str,
    new_text: str,
    kind: str = "asyncapi",
    consumer: str = "",
) -> dict[str, object]:
    """Compare two spec documents. `consumer` is named on every breaking finding."""
    old = yaml.safe_load(old_text) or {}
    new = yaml.safe_load(new_text) or {}
    if not isinstance(old, dict) or not isinstance(new, dict):
        raise ValueError("contract documents must be YAML maps")
    if kind == "openapi":
        breaks = openapi_breaking(old, new)
    elif kind == "asyncapi":
        breaks = asyncapi_breaking(old, new)
    elif kind == "pact":
        breaks = pact_breaking(old, new)
        if not consumer:
            named = old.get("consumer")
            if isinstance(named, dict) and isinstance(named.get("name"), str):
                consumer = named["name"]
    else:
        raise ValueError(f"unknown contract kind {kind}")
    who = f" breaks {consumer}" if consumer else ""
    failures = [{"kind": "contract", "detail": f"{item}{who}"} for item in breaks]
    return {"ok": not failures, "failures": failures}
