"""Auth, IDOR, mass-assignment, and verbose-error checks from environment config."""

import re
from typing import Any

import httpx

from qa_mcp.config.load import load_environment
from qa_mcp.config.models import Environment, SecurityConfig, SecurityUser
from qa_mcp.ids import validate_service
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import SPECS

_VERBOSE = ("Traceback", "SELECT ")
_SECRET = re.compile(r"\{\{\s*secret:([^}]+)\s*\}\}")


async def run_security_checks(service: str, env: str, event_id: int = 42) -> dict[str, Any]:
    """Probe one service using its environment security section. Findings use kind security."""
    del event_id
    validate_service(service)
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.SECURITY)
    base = environment.base_urls[service].rstrip("/")
    import asyncio

    from qa_mcp.spec.openapi import ensure_loaded

    config = environment.security
    skipped: list[str] = []
    mode = "configured"
    try:
        await asyncio.to_thread(ensure_loaded, service, base)
    except ValueError as exc:
        if config is None:
            return {
                "ok": False,
                "status": "not_configured",
                "detail": "no `security` section, and no OpenAPI to derive one from: "
                + str(exc)[:300],
                "failures": [],
            }
        skipped.append(f"missing_auth: {str(exc)[:200]}")
    if config is None:
        # No credentials needed for missing/invalid-auth and verbose-error checks: derive the
        # auth header from the OpenAPI security schemes and skip the user-based checks.
        from qa_mcp.discovery.auth import discover_auth

        derived = discover_auth(service)
        suggestion = derived.get("suggested_security") or {}
        config = SecurityConfig(
            users={},
            auth_header=str(suggestion.get("auth_header") or "Authorization: Bearer {token}"),
        )
        skipped = [
            "idor: needs `security.users` (two test accounts)",
            "mass_assignment: needs `security.users`",
        ]
        mode = "derived from OpenAPI (no `security` section)"
    resolver = SecretResolver()
    findings: list[dict[str, str]] = []
    texts: list[str] = []
    async with httpx.AsyncClient(base_url=base, timeout=10) as http:
        tokens = {
            name: await _token(http, user, environment, resolver)
            for name, user in config.users.items()
        }
        texts.extend(await _missing_auth(http, service, environment, config, findings))
        texts.extend(await _idor(http, config, tokens, findings))
        texts.extend(await _mass_assignment(http, config, tokens, findings))
    if any(marker in text for text in texts for marker in _VERBOSE):
        findings.append(
            {
                "kind": "security",
                "check": "verbose_error",
                "detail": "a response body contains a stack trace or SQL",
            }
        )
    return {"ok": not findings, "failures": findings, "mode": mode, "skipped": skipped}


async def _token(
    http: httpx.AsyncClient,
    user: SecurityUser,
    environment: Environment,
    resolver: SecretResolver,
) -> str:
    if user.token:
        rendered = _render(user.token, environment, resolver)
        if not isinstance(rendered, str):
            raise ValueError("security token must be a string")
        return resolver.resolve(rendered)
    login = user.login
    if login is None:
        raise ValueError("security user needs login or token")
    method, path = login.call.split(" ", 1)
    rendered_body = _render(login.body, environment, resolver)
    response = await http.request(
        method, path, json=rendered_body if isinstance(rendered_body, dict) else None
    )
    response.raise_for_status()
    token = _path(response.json(), login.extract)
    if not isinstance(token, str) or not token:
        raise RuntimeError("login did not return a token")
    return token


async def _missing_auth(
    http: httpx.AsyncClient,
    service: str,
    environment: Environment,
    config: SecurityConfig,
    findings: list[dict[str, str]],
) -> list[str]:
    loaded = SPECS.get(service)
    if loaded is None:
        return []
    texts: list[str] = []
    garbage = _header(config.auth_header, "not-a-token")
    from qa_mcp.discovery.auth import effective_security

    for endpoint in loaded.endpoints:
        if not effective_security(loaded, endpoint):
            continue
        if environment.is_production and endpoint.method != "GET":
            continue
        path = re.sub(r"\{[^}]+\}", "1", endpoint.path)
        for headers in ({}, garbage):
            response = await http.request(endpoint.method, path, headers=headers)
            texts.append(response.text)
            if response.status_code < 400:
                findings.append(
                    {
                        "kind": "security",
                        "check": "missing_auth",
                        "detail": (
                            f"{endpoint.method} {endpoint.path} without a valid token "
                            f"returned {response.status_code}"
                        ),
                    }
                )
    return texts


async def _idor(
    http: httpx.AsyncClient,
    config: SecurityConfig,
    tokens: dict[str, str],
    findings: list[dict[str, str]],
) -> list[str]:
    names = list(config.users)
    if len(names) < 2 or not config.idor_resources:
        return []
    owner, other = names[0], names[1]
    texts: list[str] = []
    for resource in config.idor_resources:
        created, text = await _call(
            http, resource.create, resource.body, tokens[owner], config, resource.id_path
        )
        texts.append(text)
        if created is None:
            findings.append(
                {
                    "kind": "security",
                    "check": "setup",
                    "detail": f"{resource.create} did not return an id",
                }
            )
            continue
        response = await http.request(
            *_read_call(resource.read, str(created)),
            headers=_header(config.auth_header, tokens[other]),
        )
        texts.append(response.text)
        if response.status_code not in {403, 404}:
            findings.append(
                {
                    "kind": "security",
                    "check": "idor",
                    "detail": (
                        f"IDOR {resource.read} as {other} returned {response.status_code}; "
                        f"{owner} created the resource"
                    ),
                }
            )
    return texts


async def _mass_assignment(
    http: httpx.AsyncClient,
    config: SecurityConfig,
    tokens: dict[str, str],
    findings: list[dict[str, str]],
) -> list[str]:
    if not config.mass_assignment_fields or not config.idor_resources:
        return []
    owner = next(iter(tokens))
    texts: list[str] = []
    resource = config.idor_resources[0]
    body = dict(resource.body)
    for field in config.mass_assignment_fields:
        body[field] = "qa-mcp-probe"
    created, text = await _call(
        http, resource.create, body, tokens[owner], config, resource.id_path
    )
    texts.append(text)
    if created is None:
        return texts
    response = await http.request(
        *_read_call(resource.read, str(created)),
        headers=_header(config.auth_header, tokens[owner]),
    )
    texts.append(response.text)
    saved = [field for field in config.mass_assignment_fields if field in response.text]
    if saved:
        findings.append(
            {
                "kind": "security",
                "check": "mass_assignment",
                "detail": f"{resource.create} saved {', '.join(saved)}",
            }
        )
    return texts


async def _call(
    http: httpx.AsyncClient,
    call: str,
    body: dict[str, object],
    token: str,
    config: SecurityConfig,
    id_path: str,
) -> tuple[object | None, str]:
    method, path = call.split(" ", 1)
    response = await http.request(
        method, path, json=body, headers=_header(config.auth_header, token)
    )
    if response.status_code >= 400:
        return None, response.text
    payload: object = {}
    if "json" in response.headers.get("content-type", ""):
        payload = response.json()
    return _path(payload, id_path), response.text


def _read_call(template: str, created: str) -> tuple[str, str]:
    read = template.replace("{id}", created)
    method, _, path = read.partition(" ")
    if not path.startswith("/"):
        return "GET", read
    return method, path


def _header(template: str, token: str) -> dict[str, str]:
    rendered = template.replace("{token}", token)
    name, _, value = rendered.partition(":")
    return {name.strip(): value.strip()}


def _path(payload: object, path: str) -> object | None:
    if not isinstance(payload, dict) or not path.startswith("$."):
        return None
    current: object = payload
    for part in path[2:].split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _render(value: object, environment: Environment, resolver: SecretResolver) -> object:
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            ref = environment.secrets.get(match.group(1).strip(), match.group(0))
            return resolver.resolve(ref) if ref.startswith(("env:", "file:", "vault:")) else ref

        return _SECRET.sub(replace, value)
    if isinstance(value, dict):
        return {key: _render(item, environment, resolver) for key, item in value.items()}
    if isinstance(value, list):
        return [_render(item, environment, resolver) for item in value]
    return value
