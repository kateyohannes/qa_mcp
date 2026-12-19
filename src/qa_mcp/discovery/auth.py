"""#10: discover how a service authenticates, from its OpenAPI document and (optionally) one
live unauthenticated GET. Produces a draft `security:` environment section; secret values are
never filled in (they stay references for a person to point at Vault or env)."""

from typing import Any

import httpx

from qa_mcp.spec.openapi import SPECS, Endpoint, LoadedSpec


def effective_security(spec: LoadedSpec, endpoint: Endpoint) -> list[str]:
    """The operation's own requirement when it sets one (`[]` = public), else the default."""
    return endpoint.security if endpoint.security_explicit else spec.default_security


def describe_scheme(name: str, scheme: dict[str, Any]) -> dict[str, Any]:
    kind = str(scheme.get("type") or "")
    out: dict[str, Any] = {"name": name, "type": kind}
    if kind == "http":
        out["scheme"] = scheme.get("scheme")
        bearer = scheme.get("scheme") == "bearer"
        out["header"] = "Authorization: Bearer {token}" if bearer else "Authorization: Basic ..."
    elif kind == "apiKey":
        out["in"] = scheme.get("in")
        out["param"] = scheme.get("name")
        if scheme.get("in") == "header":
            out["header"] = f"{scheme.get('name')}: {{token}}"
    elif kind == "oauth2":
        raw_flows = scheme.get("flows")
        flows: dict[str, Any] = raw_flows if isinstance(raw_flows, dict) else {}
        out["flows"] = {
            flow: {k: v for k, v in body.items() if k in {"tokenUrl", "authorizationUrl", "scopes"}}
            for flow, body in flows.items()
            if isinstance(body, dict)
        }
        out["header"] = "Authorization: Bearer {token}"
    elif kind == "openIdConnect":
        out["openIdConnectUrl"] = scheme.get("openIdConnectUrl")
        out["header"] = "Authorization: Bearer {token}"
    elif kind == "basic":  # Swagger 2
        out["header"] = "Authorization: Basic ..."
    return out


def discover_auth(service: str) -> dict[str, Any]:
    spec = SPECS.get(service)
    if spec is None:
        raise KeyError(f"no OpenAPI loaded for {service}; call load_openapi first")
    schemes = [describe_scheme(n, s) for n, s in spec.security_schemes.items()]
    usage: dict[str, int] = {}
    public: list[str] = []
    for endpoint in spec.endpoints:
        names = effective_security(spec, endpoint)
        if not names:
            public.append(f"{endpoint.method} {endpoint.path}")
        for name in names:
            usage[name] = usage.get(name, 0) + 1
    primary = max(usage, key=lambda n: usage[n]) if usage else None
    header = next((s.get("header") for s in schemes if s["name"] == primary), None)
    login = _login_endpoint(spec)
    suggestion: dict[str, Any] | None = None
    if primary is not None:
        user: dict[str, Any] = (
            {
                "login": {
                    "call": login,
                    "body": {
                        "username": "{{secret:qa_user_a}}",
                        "password": "{{secret:qa_pass_a}}",
                    },
                    "extract": "$.access_token",
                }
            }
            if login
            else {"token": "vault:<path>#<key>"}
        )
        suggestion = {
            "users": {"a": user, "b": {"token": "vault:<path>#<key-of-a-second-user>"}},
            "auth_header": header or "Authorization: Bearer {token}",
            "idor_resources": [],
            "mass_assignment_fields": [],
        }
    return {
        "service": service,
        "schemes": schemes,
        "secured_endpoints_by_scheme": usage,
        "public_endpoints": public[:50],
        "login_endpoint": login,
        "suggested_security": suggestion,
        "notes": [
            "Fill the secret refs with test accounts (Vault or env); values are never stored here.",
            "public_endpoints are operations with `security: []` or no requirement at all.",
        ],
    }


async def probe_auth(service: str, base_url: str) -> dict[str, Any]:
    """Call the first secured GET without parameters and no credentials; report the status
    and WWW-Authenticate header the live API returns."""
    spec = SPECS.get(service)
    if spec is None:
        raise KeyError(f"no OpenAPI loaded for {service}; call load_openapi first")
    target = next(
        (
            e
            for e in spec.endpoints
            if e.method == "GET" and effective_security(spec, e) and "{" not in e.path
        ),
        None,
    )
    if target is None:
        return {"probed": None, "note": "no secured GET without path parameters"}
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.get(base_url.rstrip("/") + target.path)
    return {
        "probed": f"GET {target.path}",
        "status": response.status_code,
        "www_authenticate": response.headers.get("www-authenticate"),
        "enforced": response.status_code in {401, 403},
    }


def _login_endpoint(spec: LoadedSpec) -> str | None:
    for endpoint in spec.endpoints:
        lowered = endpoint.path.lower()
        if endpoint.method == "POST" and any(
            word in lowered for word in ("login", "token", "auth/sign", "signin", "session")
        ):
            return f"POST {endpoint.path}"
    return None
