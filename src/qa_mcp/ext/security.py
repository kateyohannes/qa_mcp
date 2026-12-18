"""Auth, IDOR, mass-assignment, and verbose-error checks against one service."""

from typing import Any

import httpx

from qa_mcp.config.load import load_environment
from qa_mcp.ids import validate_service

_LEAKED_FIELDS = ("role", "is_admin", "price")
_VERBOSE = ("Traceback", "SELECT ")


async def run_security_checks(service: str, env: str, event_id: int = 42) -> dict[str, Any]:
    """Probe the demo order API with two users. Findings use kind `security`."""
    validate_service(service)
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.SECURITY)
    base = environment.base_urls[service].rstrip("/")
    findings: list[dict[str, str]] = []
    async with httpx.AsyncClient(base_url=base, timeout=10) as http:
        alice = await _login(http, "alice")
        bob = await _login(http, "bob")
        created = await http.post(
            "/orders",
            json={"event_id": event_id, "qty": 1},
            headers={"Authorization": f"Bearer {alice}"},
        )
        if created.status_code != 201:
            findings.append(
                {
                    "kind": "security",
                    "check": "setup",
                    "detail": f"alice POST /orders returned {created.status_code}",
                }
            )
            return {"ok": False, "failures": findings}
        order_id = int(created.json()["id"])
        missing = await http.get(f"/orders/{order_id}")
        if missing.status_code not in (401, 403):
            findings.append(
                {
                    "kind": "security",
                    "check": "missing_auth",
                    "detail": f"GET /orders/{order_id} without auth returned {missing.status_code}",
                }
            )
        other = await http.get(
            f"/orders/{order_id}",
            headers={"Authorization": f"Bearer {bob}"},
        )
        if other.status_code not in (403, 404):
            findings.append(
                {
                    "kind": "security",
                    "check": "idor",
                    "detail": (
                        f"IDOR GET /orders/{order_id} as bob returned {other.status_code}; "
                        "alice created the order"
                    ),
                }
            )
        extra = await http.post(
            "/orders",
            json={
                "event_id": event_id,
                "qty": 1,
                "role": "admin",
                "is_admin": True,
                "price": 0,
            },
            headers={"Authorization": f"Bearer {alice}"},
        )
        body = extra.json() if "json" in extra.headers.get("content-type", "") else {}
        if isinstance(body, dict):
            leaked = [key for key in _LEAKED_FIELDS if key in body]
            if leaked:
                findings.append(
                    {
                        "kind": "security",
                        "check": "mass_assignment",
                        "detail": f"POST /orders saved {', '.join(leaked)}",
                    }
                )
        bad = await http.post("/orders", json={"event_id": event_id, "qty": 0})
        if any(marker in bad.text for marker in _VERBOSE):
            findings.append(
                {
                    "kind": "security",
                    "check": "verbose_error",
                    "detail": "POST /orders error body contains a stack trace or SQL",
                }
            )
    return {"ok": not findings, "failures": findings}


async def _login(http: httpx.AsyncClient, username: str) -> str:
    response = await http.post("/auth/login", json={"username": username})
    response.raise_for_status()
    token = response.json().get("access_token")
    if not isinstance(token, str) or not token:
        raise RuntimeError(f"login for {username} did not return a token")
    return token
