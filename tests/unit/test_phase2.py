"""Suite expansion, worker pool, reports, and the CLI."""

import asyncio
from pathlib import Path

import httpx
import pytest
import respx
from sqlalchemy import func, select
from typer.testing import CliRunner

from qa_mcp.cli import app
from qa_mcp.config.models import Environment
from qa_mcp.engine.runs import Engine
from qa_mcp.engine.suite import expand_suite, load_suite
from qa_mcp.runner.models import Failure, RedactedRequest, ScenarioResult, StepResult
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.store.db import RunRow, Store

ENV = """
name: lab
base_urls: {order-svc: http://order.test}
connections: {}
concurrency_per_service: {order-svc: 2}
"""

PRODUCTION = """
name: prod
base_urls: {order-svc: http://order.test}
connections: {}
is_production: true
"""


def _scenario(directory: Path, name: str, *, tags: str = "[smoke]") -> Path:
    folder = directory / "scenarios"
    folder.mkdir(exist_ok=True)
    path = folder / f"{name}.yaml"
    path.write_text(
        f"scenario: {name}\ntags: {tags}\nsteps:\n  - name: ping\n    call: GET /health\n"
        "    service: order-svc\n",
        encoding="utf-8",
    )
    return path


def _suite(directory: Path, pattern: str, *, timeout: str = "5s", concurrency: int = 10) -> Path:
    path = directory / "suite.yaml"
    path.write_text(
        "suite: demo\n"
        f"include:\n  paths: [{pattern!r}]\n"
        f"concurrency: {concurrency}\ntimeout_per_scenario: {timeout}\n",
        encoding="utf-8",
    )
    return path


def _ok(name: str, *, fail: bool = False) -> ScenarioResult:
    return ScenarioResult(
        scenario=name,
        ok=not fail,
        duration_ms=5,
        steps=[
            StepResult(
                name="ping",
                ok=not fail,
                status=500 if fail else 200,
                elapsed_ms=5,
                trace_id="trace-1",
                failures=[] if not fail else [Failure(kind="status", detail="wanted 200")],
                request=RedactedRequest(method="GET", url="http://order.test/health"),
            )
        ],
    )


def test_suite_filters_tags_and_rejects_invalid_scenarios(tmp_path: Path) -> None:
    keep = _scenario(tmp_path, "keep")
    _scenario(tmp_path, "slow", tags="[smoke, slow]")
    _scenario(tmp_path, "other", tags="[other]")
    broken = tmp_path / "scenarios" / "broken.yaml"
    broken.write_text(
        "scenario: broken\nsteps:\n  - name: bad\n    call: GET /x\n    expect: {stauts: 200}\n",
        encoding="utf-8",
    )
    spec, path = load_suite(str(_suite(tmp_path, "scenarios/*.yaml")))
    spec.include.tags = ["smoke"]
    spec.exclude.tags = ["slow"]
    with pytest.raises(ValueError, match="broken.yaml"):
        expand_suite(spec, path)
    broken.unlink()
    selected = expand_suite(spec, path)
    assert selected == [keep.resolve()]


async def test_invalid_scenario_does_not_create_a_run(tmp_path: Path) -> None:
    (tmp_path / "scenarios").mkdir()
    (tmp_path / "scenarios" / "broken.yaml").write_text(
        "scenario: broken\nsteps:\n  - name: bad\n    call: GET /x\n    expect: {stauts: 200}\n",
        encoding="utf-8",
    )
    env = tmp_path / "env.yaml"
    env.write_text(ENV, encoding="utf-8")
    suite = _suite(tmp_path, "scenarios/*.yaml")
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    engine = Engine(store)
    with pytest.raises(ValueError):
        await engine.start(str(suite), str(env), triggered_by="test")
    async with store.sessions() as session:
        count = await session.scalar(select(func.count()).select_from(RunRow))
    assert count == 0


async def test_service_limit_timeout_and_cancel(tmp_path: Path) -> None:
    for index in range(8):
        _scenario(tmp_path, f"job{index}")
    env = tmp_path / "env.yaml"
    env.write_text(ENV, encoding="utf-8")
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    current = 0
    max_seen = 0

    async def runner(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        nonlocal current, max_seen
        current += 1
        max_seen = max(max_seen, current)
        try:
            await asyncio.sleep(0.05)
        finally:
            current -= 1
        return _ok(getattr(scenario, "scenario", "job"))

    engine = Engine(store, runner=runner)
    started = await engine.start(
        str(_suite(tmp_path, "scenarios/job*.yaml", concurrency=10)), str(env), "test"
    )
    await engine.wait(started["run_id"])
    snapshot = await engine.status(started["run_id"])
    assert snapshot["status"] == "passed"
    assert snapshot["done"] == 8
    assert max_seen == 2

    finished = asyncio.Event()

    async def slow(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        try:
            await asyncio.sleep(5)
        finally:
            finished.set()
        return _ok(getattr(scenario, "scenario", "job"))

    store2 = Store(f"sqlite+aiosqlite:///{tmp_path / 'timeout.db'}")
    timeout_engine = Engine(store2, runner=slow)
    started = await timeout_engine.start(
        str(_suite(tmp_path, "scenarios/job0.yaml", timeout="50ms", concurrency=1)),
        str(env),
        "test",
    )
    await timeout_engine.wait(started["run_id"])
    rows = await store2.scenarios(started["run_id"])
    assert rows[0]["error"] == "timeout"
    assert finished.is_set()

    calls = 0

    async def cancellable(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.3)
        return _ok(getattr(scenario, "scenario", "job"))

    store3 = Store(f"sqlite+aiosqlite:///{tmp_path / 'cancel.db'}")
    cancel_engine = Engine(store3, runner=cancellable)
    started = await cancel_engine.start(
        str(_suite(tmp_path, "scenarios/job*.yaml", concurrency=2)), str(env), "test"
    )
    await asyncio.sleep(0.05)
    await cancel_engine.cancel(started["run_id"])
    await asyncio.wait_for(cancel_engine.wait(started["run_id"]), timeout=5)
    snapshot = await cancel_engine.status(started["run_id"])
    assert snapshot["status"] == "cancelled"
    assert calls < 8
    assert snapshot["done"] == 8


async def test_finished_rows_survive_stopping_the_drive(tmp_path: Path) -> None:
    for index in range(4):
        _scenario(tmp_path, f"slow{index}")
    env = tmp_path / "env.yaml"
    env.write_text(ENV, encoding="utf-8")
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")

    async def runner(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        await asyncio.sleep(0.15)
        return _ok(getattr(scenario, "scenario", "slow"))

    engine = Engine(store, runner=runner)
    started = await engine.start(
        str(_suite(tmp_path, "scenarios/slow*.yaml", concurrency=1)), str(env), "test"
    )
    for _ in range(50):
        if (await engine.status(started["run_id"]))["done"] >= 1:
            break
        await asyncio.sleep(0.05)
    engine._drives[started["run_id"]].cancel()
    await engine.wait(started["run_id"])
    rows = await store.scenarios(started["run_id"])
    assert len(rows) >= 1


async def test_production_is_refused_unless_read_only(tmp_path: Path) -> None:
    _scenario(tmp_path, "one")
    env = tmp_path / "prod.yaml"
    env.write_text(PRODUCTION, encoding="utf-8")
    suite = _suite(tmp_path, "scenarios/one.yaml")
    engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"))
    with pytest.raises(PermissionError):
        await engine.start(str(suite), str(env), "test")
    text = suite.read_text(encoding="utf-8") + "allow_production: true\nread_only: true\n"
    suite.write_text(text, encoding="utf-8")
    env.write_text(PRODUCTION + "allow_production_reads: true\n", encoding="utf-8")

    async def runner(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        return _ok(getattr(scenario, "scenario", "one"))

    engine.runner = runner
    started = await engine.start(str(suite), str(env), "test")
    await engine.wait(started["run_id"])
    assert (await engine.status(started["run_id"]))["status"] == "passed"


async def test_junit_counts_and_failure_text(tmp_path: Path) -> None:
    _scenario(tmp_path, "bad")
    env = tmp_path / "env.yaml"
    env.write_text(ENV, encoding="utf-8")

    async def runner(
        scenario: object, environment: Environment, resolver: SecretResolver
    ) -> ScenarioResult:
        del environment, resolver
        return _ok(getattr(scenario, "scenario", "bad"), fail=True)

    engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"), runner=runner)
    started = await engine.start(
        str(_suite(tmp_path, "scenarios/bad.yaml", concurrency=1)), str(env), "test"
    )
    await engine.wait(started["run_id"])
    from qa_mcp.paths import reports_root

    text = (reports_root() / started["run_id"] / "report.junit.xml").read_text()
    html = (reports_root() / started["run_id"] / "report.html").read_text()
    assert text.count("<testsuite ") == 1
    assert text.count("<testcase ") == 1
    assert "status: wanted 200" in text
    assert "trace_id=trace-1" in text
    assert "bad" in html


def test_cli_exit_codes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_DB", f"sqlite+aiosqlite:///{tmp_path / 'cli.db'}")
    import qa_mcp.engine.runs as runs

    runs._engine = None
    runner = CliRunner()
    missing = runner.invoke(
        app, ["run", "--suite", str(tmp_path / "missing.yaml"), "--env", "local"]
    )
    assert missing.exit_code == 2

    scenario = _scenario(tmp_path, "cli")
    scenario.write_text(
        "scenario: cli\nsteps:\n  - name: ping\n    call: GET /health\n"
        "    service: order-svc\n    expect: {status: 200}\n",
        encoding="utf-8",
    )
    env = tmp_path / "env.yaml"
    env.write_text(ENV, encoding="utf-8")
    suite = _suite(tmp_path, "scenarios/cli.yaml", concurrency=1)
    spec = {
        "openapi": "3.0.3",
        "info": {"title": "t", "version": "1"},
        "paths": {"/health": {"get": {"responses": {"200": {"description": "ok"}}}}},
    }
    with respx.mock:
        respx.get("http://order.test/openapi.json").mock(
            return_value=httpx.Response(200, json=spec)
        )
        respx.get("http://order.test/health").mock(return_value=httpx.Response(500, text="nope"))
        failed = runner.invoke(
            app,
            ["run", "--suite", str(suite), "--env", str(env), "--junit", str(tmp_path / "out.xml")],
        )
    assert failed.exit_code == 1
    assert (tmp_path / "out.xml").is_file()
    runs._engine = None
    with respx.mock:
        respx.get("http://order.test/openapi.json").mock(
            return_value=httpx.Response(200, json=spec)
        )
        respx.get("http://order.test/health").mock(return_value=httpx.Response(200, text="ok"))
        passed = runner.invoke(
            app, ["run", "--suite", str(suite), "--env", str(env), "--fail-on-error"]
        )
    assert passed.exit_code == 0
