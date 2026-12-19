"""One public API. It checks the session, then forwards the call to the owning service."""

import os
from collections.abc import Iterable

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

app = FastAPI(title="edunex", version="1.0.0")

IDENTITY = os.environ.get("IDENTITY_URL", "http://127.0.0.1:8011")
INTERNAL = os.environ.get("EDUNEX_INTERNAL_TOKEN", "dev-internal-token")
PUBLIC = {("POST", "/api/v1/session")}

ROUTES: tuple[tuple[str, str], ...] = (
    ("/api/v1/session", IDENTITY),
    ("/api/v1/me", IDENTITY),
    ("/api/v1/users", IDENTITY),
    ("/api/v1/roles", IDENTITY),
    ("/api/v1/role-assignments", IDENTITY),
    ("/api/v1/school", os.environ.get("ORGANIZATION_URL", "http://127.0.0.1:8012")),
    ("/api/v1/branches", os.environ.get("ORGANIZATION_URL", "http://127.0.0.1:8012")),
    ("/api/v1/branch-moves", os.environ.get("ORGANIZATION_URL", "http://127.0.0.1:8012")),
    ("/api/v1/students", os.environ.get("PEOPLE_URL", "http://127.0.0.1:8013")),
    ("/api/v1/guardians", os.environ.get("PEOPLE_URL", "http://127.0.0.1:8013")),
    ("/api/v1/guardian-links", os.environ.get("PEOPLE_URL", "http://127.0.0.1:8013")),
    ("/api/v1/teachers", os.environ.get("PEOPLE_URL", "http://127.0.0.1:8013")),
    ("/api/v1/academic-years", os.environ.get("ACADEMICS_URL", "http://127.0.0.1:8014")),
    ("/api/v1/grades", os.environ.get("ACADEMICS_URL", "http://127.0.0.1:8014")),
    ("/api/v1/subjects", os.environ.get("ACADEMICS_URL", "http://127.0.0.1:8014")),
    ("/api/v1/classes", os.environ.get("ACADEMICS_URL", "http://127.0.0.1:8014")),
    ("/api/v1/class-subjects", os.environ.get("ACADEMICS_URL", "http://127.0.0.1:8014")),
    ("/api/v1/attendance", os.environ.get("ASSESSMENT_URL", "http://127.0.0.1:8015")),
    ("/api/v1/marks", os.environ.get("ASSESSMENT_URL", "http://127.0.0.1:8015")),
    ("/api/v1/fees", os.environ.get("BILLING_URL", "http://127.0.0.1:8016")),
    ("/api/v1/invoices", os.environ.get("BILLING_URL", "http://127.0.0.1:8016")),
    ("/api/v1/payments", os.environ.get("BILLING_URL", "http://127.0.0.1:8016")),
    ("/api/v1/messages", os.environ.get("MESSAGING_URL", "http://127.0.0.1:8017")),
    ("/api/v1/audit-entries", os.environ.get("AUDIT_URL", "http://127.0.0.1:8018")),
    ("/api/v1/system", os.environ.get("AUDIT_URL", "http://127.0.0.1:8018")),
)


def owner_of(path: str) -> str | None:
    """Longest prefix wins, so /api/v1/class-subjects is not sent to /api/v1/classes."""
    assessment = os.environ.get("ASSESSMENT_URL", "http://127.0.0.1:8015")
    if path.startswith("/api/v1/students/") and (
        path.endswith("/attendance") or path.endswith("/marks")
    ):
        return assessment
    found: str | None = None
    length = -1
    for prefix, base in ROUTES:
        if path == prefix or path.startswith(prefix + "/"):
            if len(prefix) > length:
                found = base
                length = len(prefix)
    return found


def session_token(request: Request) -> str | None:
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        token = header.split(" ", 1)[1].strip()
        return token or None
    cookie = request.cookies.get("edunex_session")
    return cookie or None


def is_public(method: str, path: str) -> bool:
    return (method.upper(), path.split("?", 1)[0]) in PUBLIC


@app.get("/health/live")
def live() -> dict[str, str]:
    return {"status": "live"}


@app.get("/health/ready")
async def ready() -> JSONResponse:
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(f"{IDENTITY}/health/ready")
    except httpx.HTTPError as exc:
        return JSONResponse({"status": "not_ready", "detail": str(exc)}, status_code=503)
    if response.status_code != 200:
        return JSONResponse({"status": "not_ready"}, status_code=503)
    return JSONResponse({"status": "ready"})


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
async def forward(path: str, request: Request) -> Response:
    full = "/" + path
    target = owner_of(full)
    if target is None:
        return JSONResponse({"detail": "not found"}, status_code=404)
    user: dict[str, object] | None = None
    token = session_token(request)
    if not is_public(request.method, full):
        if not token:
            return JSONResponse({"detail": "authentication required"}, status_code=401)
        user = await _lookup(token)
        if user is None:
            return JSONResponse({"detail": "authentication required"}, status_code=401)
    body = await request.body()
    headers = _forward_headers(request, user)
    query = str(request.url.query)
    url = f"{target}{full}" + (f"?{query}" if query else "")
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            upstream = await client.request(request.method, url, content=body, headers=headers)
    except httpx.HTTPError as exc:
        return JSONResponse({"detail": f"upstream unavailable: {exc}"}, status_code=503)
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        headers=_response_headers(upstream.headers.multi_items()),
    )


async def _lookup(token: str) -> dict[str, object] | None:
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            response = await client.get(
                f"{IDENTITY}/internal/sessions/current",
                headers={"X-Edunex-Internal": INTERNAL, "X-Session-Token": token},
            )
    except httpx.HTTPError:
        return None
    if response.status_code != 200:
        return None
    body = response.json()
    if not isinstance(body, dict) or "id" not in body:
        return None
    return body


def _forward_headers(request: Request, user: dict[str, object] | None) -> dict[str, str]:
    headers = {
        "X-Edunex-Internal": INTERNAL,
        "content-type": request.headers.get("content-type", "application/json"),
    }
    trace = request.headers.get("traceparent")
    if trace:
        headers["traceparent"] = trace
    cookie = request.headers.get("cookie")
    if cookie:
        headers["cookie"] = cookie
    authorization = request.headers.get("authorization")
    if authorization:
        headers["authorization"] = authorization
    if user is not None:
        headers["X-Edunex-User"] = str(user.get("id", ""))
        headers["X-Edunex-Login"] = str(user.get("login", ""))
        roles = user.get("roles")
        if isinstance(roles, Iterable) and not isinstance(roles, str):
            headers["X-Edunex-Roles"] = ",".join(str(role) for role in roles)
    return headers


def _response_headers(items: list[tuple[str, str]]) -> dict[str, str]:
    """Keep a single Set-Cookie. Starlette's mapping keeps the last one, which is the session."""
    kept: dict[str, str] = {}
    for key, value in items:
        if key.lower() in {"content-length", "transfer-encoding", "connection"}:
            continue
        kept[key] = value
    return kept
