"""#6: poll stores that have no watcher (ClickHouse, Elasticsearch, S3/MinIO, any REST API, or
a read-only SQL query) until they show the expected state."""

import asyncio
import time
from collections.abc import Callable
from typing import Any

import httpx
from jsonpath_ng.parser import parse as parse_jsonpath

from qa_mcp.config.models import Environment, ProbeExpect
from qa_mcp.journey.expr import same
from qa_mcp.optional import need
from qa_mcp.runner.models import EffectReport, Failure, StepResult
from qa_mcp.runner.step import _render_value
from qa_mcp.runner.waits import wait_s
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.hub import reveal

_SQL_KINDS = {"postgres", "mysql", "oracle", "oracle_poll"}
Observation = tuple[bool, str]


async def run_probes(
    probes: list[ProbeExpect],
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
    result: StepResult,
    *,
    interval: float = 0.25,
) -> None:
    reports = await asyncio.gather(
        *[_poll(probe, environment, resolver, context, secret, interval) for probe in probes]
    )
    for report in reports:
        result.effects.append(report)
        if not report.met:
            result.failures.append(
                Failure(
                    kind="infra" if report.unavailable else "effect",
                    detail=f"{report.expectation} not met",
                )
            )
    result.ok = not result.failures


async def _poll(
    probe: ProbeExpect,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
    interval: float,
) -> EffectReport:
    deadline = time.monotonic() + wait_s(probe.within)
    last = "not run"
    negative = probe.rows == 0
    while True:
        try:
            ok, last = await observe(probe, environment, resolver, context, secret)
            error = ""
        except Exception as exc:
            ok, last = False, f"error: {REDACTOR.scrub(str(exc))}"[:300]
            error = last
        if (not ok if negative else ok) or time.monotonic() >= deadline:
            return EffectReport(
                expectation=f"probe {probe.name}",
                stage=probe.stage if probe.sql and (probe.expect or probe.rows is not None) else "",
                met=ok,
                unavailable=error,
                matched=[last] if ok else [],
                near_misses=[] if ok else [last],
            )
        await asyncio.sleep(interval)


async def observe(
    probe: ProbeExpect,
    environment: Environment,
    resolver: SecretResolver,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> Observation:
    connection = environment.connections.get(probe.connection)
    if connection is None:
        raise KeyError(f"environment {environment.name!r} has no connection {probe.connection!r}")
    url = reveal(connection.url, environment, resolver)
    if probe.http is not None:
        if connection.kind != "http":
            raise ValueError(f"http probe needs an `http` connection, not {connection.kind}")
        headers_option = connection.options.get("headers")
        headers: dict[str, str] = {}
        if isinstance(headers_option, dict):
            headers = {
                str(k): reveal(str(v), environment, resolver) for k, v in headers_option.items()
            }
        return await _http(probe, url, headers, context, secret)
    if connection.kind not in _SQL_KINDS:
        raise ValueError(
            f"sql probe needs a postgres/mysql/oracle connection, not {connection.kind}"
        )
    params = _render_value(probe.params, context, secret)
    rows = await _sql(
        connection.kind, url, str(probe.sql), params if isinstance(params, dict) else {}
    )
    return check_rows(probe, rows, context, secret)


async def _http(
    probe: ProbeExpect,
    base: str,
    headers: dict[str, str],
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> Observation:
    assert probe.http is not None
    path = str(_render_value(probe.http.path, context, secret))
    merged = {
        **headers,
        **{k: str(_render_value(v, context, secret)) for k, v in probe.http.headers.items()},
    }
    body = _render_value(probe.http.body, context, secret)
    kwargs: dict[str, Any] = {"headers": merged}
    if isinstance(body, (dict, list)):
        kwargs["json"] = body
    elif body is not None:
        kwargs["content"] = str(body)
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.request(
            probe.http.method.upper(), base.rstrip("/") + path, **kwargs
        )
    try:
        payload: object = response.json()
    except ValueError:
        payload = response.text[:2000]
    return check_http(probe, response.status_code, payload, context, secret)


def check_http(
    probe: ProbeExpect,
    status: int,
    payload: object,
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> Observation:
    if probe.status is None and not 200 <= status < 300:
        return False, f"status {status} outside default 2xx"
    if probe.status is not None and status != probe.status:
        return False, f"status {status} ≠ {probe.status}"
    for expression, expected in probe.expect.items():
        wanted = _render_value(expected, context, secret)
        matches = parse_jsonpath(expression).find(payload) if not isinstance(payload, str) else []
        if not matches:
            return False, f"{expression} found nothing"
        if not same(matches[0].value, wanted):
            values = REDACTOR.scrub({expression: [matches[0].value, wanted]})[expression]
            if isinstance(values, list):
                return False, f"{expression}: {values[0]!r} ≠ {values[1]!r}"
            return False, f"{expression}: value mismatch"
    return True, f"status {status}" + (
        f", {len(probe.expect)} field(s) matched" if probe.expect else ""
    )


def check_rows(
    probe: ProbeExpect,
    rows: list[dict[str, object]],
    context: dict[str, Any],
    secret: Callable[[str], str],
) -> Observation:
    if probe.rows is not None and len(rows) != probe.rows:
        return False, f"{len(rows)} row(s) ≠ {probe.rows}"
    if probe.expect:
        if not rows:
            return False, "no rows"
        first = {str(k).lower(): v for k, v in rows[0].items()}
        for column, expected in probe.expect.items():
            wanted = _render_value(expected, context, secret)
            actual = first.get(column.lower())
            if column.lower() not in first or not same(actual, wanted):
                values = REDACTOR.scrub({column: [actual, wanted]})[column]
                if isinstance(values, list):
                    return False, f"{column}: {values[0]!r} ≠ {values[1]!r}"
                return False, f"{column}: value mismatch"
    return True, f"{len(rows)} row(s)"


async def _sql(kind: str, url: str, sql: str, params: dict[str, object]) -> list[dict[str, object]]:
    if kind == "postgres":
        import psycopg
        from psycopg.rows import dict_row

        async with await psycopg.AsyncConnection.connect(url, connect_timeout=5) as conn:
            await conn.set_read_only(True)
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(sql, params)  # named placeholders: %(name)s
                return [dict(row) for row in await cur.fetchmany(101)]
    if kind == "mysql":
        return await asyncio.to_thread(_mysql, url, sql, params)
    return await asyncio.to_thread(_oracle, url, sql, params)


def _mysql(url: str, sql: str, params: dict[str, object]) -> list[dict[str, object]]:
    from urllib.parse import unquote, urlsplit

    need("pymysql")
    import pymysql
    import pymysql.cursors

    parts = urlsplit(url)
    connection = pymysql.connect(
        host=parts.hostname or "localhost",
        port=parts.port or 3306,
        user=unquote(parts.username or "root"),
        password=unquote(parts.password or ""),
        database=parts.path.strip("/"),
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute("START TRANSACTION READ ONLY")
            cursor.execute(sql, params)
            return [dict(row) for row in cursor.fetchmany(101)]
    finally:
        connection.close()


def _oracle(url: str, sql: str, params: dict[str, object]) -> list[dict[str, object]]:
    need("oracledb")
    import oracledb

    from qa_mcp.watchers.oracle import parse_oracle_url

    user, password, dsn = parse_oracle_url(url)
    connection = oracledb.connect(user=user, password=password, dsn=dsn)
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(sql, params)
            names = [str(d[0]) for d in cursor.description or []]
            return [dict(zip(names, row, strict=False)) for row in cursor.fetchmany(101)]
    finally:
        connection.close()
