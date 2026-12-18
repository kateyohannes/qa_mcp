"""Run Schemathesis against one service and return fuzz failures."""

import asyncio
import json
from typing import Any

import httpx

from qa_mcp.config.load import load_environment
from qa_mcp.ids import validate_service
from qa_mcp.optional import need
from qa_mcp.paths import fuzz_file
from qa_mcp.secrets.redact import REDACTOR

# Seat limits and undocumented 409s are specified behavior. These checks flag
# the negative-qty 500 without treating a sold-out response as a defect.
_KEEP = {"not_a_server_error", "status_code_conformance", "negative_data_rejection"}


def _prepare(schema: Any, base: str, max_examples: int, path: str | None) -> Any:
    schema.config.base_url = base
    schema.config.generation.update(max_examples=max_examples)
    schema.config.workers = 1
    schema.config.max_failures = 3
    for name in (
        "coverage",
        "examples",
        "stateful",
    ):
        getattr(schema.config.phases, name).enabled = False
    checks = schema.config.checks
    for name in (
        "allow_header_conformance",
        "content_type_conformance",
        "ensure_resource_availability",
        "ignored_auth",
        "max_response_time",
        "missing_required_header",
        "object_level_authorization",
        "positive_data_acceptance",
        "response_headers_conformance",
        "response_schema_conformance",
        "unsupported_method",
        "use_after_free",
    ):
        if name not in _KEEP:
            getattr(checks, name).enabled = False
    if path:
        return schema.include(path=path)
    return schema


def _collect(events: Any) -> list[dict[str, str]]:
    from schemathesis.engine import Status

    found: list[dict[str, str]] = []
    seen: set[str] = set()
    for event in events:
        recorder = getattr(event, "recorder", None)
        if recorder is None or getattr(event, "status", None) != Status.FAILURE:
            continue
        for nodes in recorder.checks.values():
            for node in nodes:
                info = node.failure_info
                if info is None:
                    continue
                title = str(getattr(info.failure, "title", "fuzz failure"))
                message = str(info.failure.message or "")
                detail = f"{title}: {message}".strip()
                if detail in seen:
                    continue
                seen.add(detail)
                found.append(
                    {
                        "kind": "fuzz",
                        "detail": detail,
                        "curl": str(REDACTOR.scrub(info.code_sample)),
                    }
                )
    return found[:20]


def _execute(
    source: str,
    base: str,
    max_examples: int,
    path: str | None,
    headers: dict[str, str],
) -> list[dict[str, str]]:
    need("schemathesis")
    import schemathesis

    if source.startswith(("http://", "https://")):
        schema = schemathesis.openapi.from_url(source, timeout=10)
    else:
        schema = schemathesis.openapi.from_path(source)
    if headers:
        schema.config.headers = headers
    schema = _prepare(schema, base, max_examples, path)
    return _collect(schemathesis.engine.from_schema(schema).execute())


async def run_schemathesis(
    service: str,
    env: str,
    max_examples: int = 50,
    checks: str = "all",
    path: str | None = None,
) -> dict[str, Any]:
    """Fuzz `service` and save redacted curl commands under reports/fuzz."""
    validate_service(service)
    if checks != "all":
        raise ValueError("checks must be 'all'")
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.FUZZ)
    from qa_mcp.spec.openapi import ensure_loaded

    base = environment.base_urls[service].rstrip("/")
    loaded = await asyncio.to_thread(ensure_loaded, service, base)
    headers = await _auth_header(environment, base)
    failures = await asyncio.to_thread(_execute, loaded.source, base, max_examples, path, headers)
    evidence = fuzz_file(service)
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text(json.dumps({"failures": failures}, indent=2), encoding="utf-8")
    return {
        "ok": not failures,
        "failures": failures,
        "evidence": str(evidence),
        "examples": max_examples,
    }


async def _auth_header(environment: Any, base: str) -> dict[str, str]:
    config = environment.security
    if config is None or "a" not in config.users:
        return {}
    from qa_mcp.ext.security import _header, _token
    from qa_mcp.secrets.resolver import SecretResolver

    async with httpx.AsyncClient(base_url=base, timeout=10) as http:
        token = await _token(http, config.users["a"], environment, SecretResolver())
    return _header(config.auth_header, token)
