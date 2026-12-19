"""Render one scenario step, send it, and assert the response."""

import time
import uuid
from collections.abc import Callable
from typing import Any

import httpx
import structlog
from jinja2 import StrictUndefined, UndefinedError
from jinja2.sandbox import SandboxedEnvironment
from jsonpath_ng.parser import parse as parse_jsonpath

from qa_mcp.config.models import CorrelationConfig, Environment, Step
from qa_mcp.runner.models import Failure, RedactedRequest, StepResult
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.spec.openapi import LoadedSpec

_JINJA = SandboxedEnvironment(undefined=StrictUndefined, autoescape=False)
TIMEOUT = httpx.Timeout(30.0, connect=5.0)


async def execute_step(
    step: Step,
    *,
    base_url: str,
    context: dict[str, Any],
    client: httpx.AsyncClient,
    spec: LoadedSpec | None,
    secret: Callable[[str], str],
    capture: dict[str, object] | None = None,
    correlation: CorrelationConfig | None = None,
) -> StepResult:
    """`capture`, when given, receives the rendered request body and the parsed response
    (journeys resolve `$.request.*` / `$.response.*` from it). Not persisted."""
    trace_id = uuid.uuid4().hex
    span_id = uuid.uuid4().hex[:16]
    traceparent = f"00-{trace_id}-{span_id}-01"
    failures: list[Failure] = []
    method = ""
    url = ""
    headers: dict[str, str] = {}
    body: object | None = None
    status: int | None = None
    excerpt = ""
    started = time.perf_counter()
    try:
        rendered_call = _render(step.call, context, secret)
        method, path = _split_call(rendered_call)
        url = base_url.rstrip("/") + path
        headers = {key: _render(value, context, secret) for key, value in step.headers.items()}
        from qa_mcp.correlation import request_headers

        headers.update(request_headers(correlation or CorrelationConfig(), trace_id, traceparent))
        body = _render_value(step.body, context, secret)
        request_kwargs: dict[str, Any] = {"headers": headers}
        if isinstance(body, (dict, list)):
            request_kwargs["json"] = body
        elif body is not None:
            request_kwargs["content"] = str(body)
        response = await client.request(method, url, **request_kwargs)
        status = response.status_code
        excerpt = str(REDACTOR.scrub(response.text))[:2048]
        payload: object | None
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if capture is not None:
            capture["request"] = body
            capture["response"] = payload
        _assert_response(step, method, path, status, payload, spec, failures, started)
        if step.extract:
            _extract(step, payload, context, failures)
    except UndefinedError as exc:
        failures.append(Failure(kind="error", detail=str(exc)))
    except Exception as exc:
        failures.append(Failure(kind="error", detail=str(exc)))
    elapsed_ms = (time.perf_counter() - started) * 1000
    if step.observe_only:
        failures.append(Failure(kind="unverified", detail="observation only; no passing verdict"))
    for failure in failures:
        failure.detail = REDACTOR.scrub(failure.detail)
    result = StepResult(
        name=step.name,
        ok=not failures,
        status=status,
        elapsed_ms=round(elapsed_ms, 3),
        trace_id=trace_id,
        failures=failures,
        request=RedactedRequest(
            method=method or "GET",
            url=str(REDACTOR.scrub(url)),
            headers=_string_headers(REDACTOR.scrub(headers)),
            body=REDACTOR.scrub(body),
        ),
        response_excerpt=str(REDACTOR.scrub(excerpt)),
    )
    structlog.get_logger().info(
        "step_finished",
        step=step.name,
        ok=result.ok,
        status=status,
        trace_id=trace_id,
    )
    return result


def _assert_response(
    step: Step,
    method: str,
    path: str,
    status: int,
    payload: object | None,
    spec: LoadedSpec | None,
    failures: list[Failure],
    started: float,
) -> None:
    expected = step.expect
    if expected.status is None and not step.observe_only and not 200 <= status < 300:
        failures.append(Failure(kind="status", detail=f"status {status} outside default 2xx"))
    if expected.status is not None:
        allowed = expected.status if isinstance(expected.status, list) else [expected.status]
        if status not in allowed:
            failures.append(Failure(kind="status", detail=f"status {status} not in {allowed}"))
    if expected.schema_:
        if spec is None:
            failures.append(
                Failure(kind="schema", detail=f"openapi is not loaded for {method} {path}")
            )
        elif payload is None:
            failures.append(Failure(kind="schema", detail="response is not JSON"))
        else:
            for detail in spec.check_response(method, path, status, payload):
                failures.append(Failure(kind="schema", detail=detail))
    for expression, expected_value in expected.json_.items():
        if payload is None:
            failures.append(Failure(kind="json", detail=f"{expression} did not match"))
            continue
        matches = parse_jsonpath(expression).find(payload)
        if not matches:
            failures.append(Failure(kind="json", detail=f"{expression} did not match"))
            continue
        if matches[0].value != expected_value:
            failures.append(
                Failure(kind="json", detail=f"{expression} did not equal expected value")
            )
    if expected.max_ms is not None:
        elapsed_ms = (time.perf_counter() - started) * 1000
        if elapsed_ms > expected.max_ms:
            failures.append(
                Failure(kind="latency", detail=f"{elapsed_ms:.0f}ms > {expected.max_ms}ms")
            )


def _extract(step: Step, payload: object, context: dict[str, Any], failures: list[Failure]) -> None:
    for name, expression in step.extract.items():
        matches = parse_jsonpath(expression).find(payload)
        if not matches:
            failures.append(
                Failure(kind="extract", detail=f"{name} from {expression} matched nothing")
            )
            continue
        context[name] = matches[0].value


def _render(template: str, context: dict[str, Any], secret: Callable[[str], str]) -> str:
    return _JINJA.from_string(template).render({**context, "secret": secret})


def _render_value(value: object, context: dict[str, Any], secret: Callable[[str], str]) -> object:
    if isinstance(value, str):
        return _render(value, context, secret)
    if isinstance(value, dict):
        return {key: _render_value(item, context, secret) for key, item in value.items()}
    if isinstance(value, list):
        return [_render_value(item, context, secret) for item in value]
    return value


def _split_call(call: str) -> tuple[str, str]:
    method, separator, path = call.strip().partition(" ")
    if not separator or not path.startswith("/"):
        raise ValueError(f"call {call!r} must look like 'POST /orders'")
    return method.upper(), path


def _string_headers(headers: object) -> dict[str, str]:
    if not isinstance(headers, dict):
        return {}
    return {str(key): str(value) for key, value in headers.items()}


def client(environment: Environment | None = None) -> httpx.AsyncClient:
    """HTTP client for steps; timeouts from the environment (http_timeout_s, connect)."""
    if environment is None:
        return httpx.AsyncClient(timeout=TIMEOUT)
    return httpx.AsyncClient(
        timeout=httpx.Timeout(
            environment.http_timeout_s, connect=environment.http_connect_timeout_s
        )
    )


_POOL: dict[str, httpx.AsyncClient] = {}


def shared_client(env: str) -> httpx.AsyncClient:
    """One client per environment, reused by worker tasks."""
    existing = _POOL.get(env)
    if existing is not None and not existing.is_closed:
        return existing
    pooled = httpx.AsyncClient(timeout=TIMEOUT, limits=httpx.Limits(max_connections=100))
    _POOL[env] = pooled
    return pooled
