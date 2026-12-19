import asyncio
import subprocess
from pathlib import Path

import httpx
import pytest
import respx

from qa_mcp.analysis.flaky import attach_flaky
from qa_mcp.config.models import ChaosHook, Environment, Scenario, ServiceEntry, ServiceMap, Step
from qa_mcp.ext.contracts import check_contracts, consumers_of
from qa_mcp.ext.inject import inject_failure
from qa_mcp.ext.notify import notify_run
from qa_mcp.ext.security import run_security_checks
from qa_mcp.gitwatch.classify import classify_range
from qa_mcp.runner.models import Failure
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.store.db import Store
from qa_mcp.watchers.mysql import MysqlBinlogWatcher, row_event
from tests.fixtures.repo_factory import _branch, _commit, _git, _write

OLD_ASYNC = """
asyncapi: '2.6.0'
channels:
  order.created:
    publish:
      message:
        payload:
          type: object
          required: [id, qty]
          properties:
            id: {type: integer}
            qty: {type: integer}
"""

NEW_ASYNC = """
asyncapi: '2.6.0'
channels:
  order.created:
    publish:
      message:
        payload:
          type: object
          required: [qty]
          properties:
            qty: {type: integer}
"""


def test_failure_kinds_cover_extensions() -> None:
    for kind in ("fuzz", "contract", "security"):
        Failure(kind=kind, detail="x")


def test_removed_required_field_breaks_payment() -> None:
    result = check_contracts(OLD_ASYNC, NEW_ASYNC, "asyncapi", "payment-svc")
    assert result["ok"] is False
    failures = result["failures"]
    assert isinstance(failures, list)
    assert any("id" in item["detail"] and "payment-svc" in item["detail"] for item in failures)
    names = consumers_of(
        "order.created",
        {
            "services": {
                "payment-svc": {"consumes": ["order.created"]},
                "order-svc": {"consumes": []},
            }
        },
    )
    assert names == ["payment-svc"]


def test_removed_openapi_path_is_breaking() -> None:
    old = "openapi: 3.0.0\npaths:\n  /orders:\n    post: {}\n"
    new = "openapi: 3.0.0\npaths: {}\n"
    result = check_contracts(old, new, "openapi", "checkout")
    assert result["ok"] is False
    failures = result["failures"]
    assert isinstance(failures, list)
    assert "removed path /orders" in failures[0]["detail"]


def test_mysql_row_events_round_trip() -> None:
    watcher = MysqlBinlogWatcher()

    async def _run() -> list[str]:
        cursor = await watcher.arm(["orders"])
        watcher.push(row_event("orders", None, {"id": 1}))
        watcher.push(row_event("payments", None, {"id": 2}))
        from datetime import UTC, datetime

        events = await watcher.collect(cursor, datetime.now(UTC))
        await watcher.close()
        return [event.op + " " + event.entity for event in events]

    assert asyncio.run(_run()) == ["INSERT orders"]


def test_pact_names_a_missing_provider_operation() -> None:
    pact = """
consumer: {name: payment-svc}
interactions:
  - request: {method: POST, path: /orders}
  - request: {method: GET, path: /missing}
"""
    provider = """
paths:
  /orders:
    post: {}
"""
    result = check_contracts(pact, provider, "pact")
    assert result["ok"] is False
    failures = result["failures"]
    assert isinstance(failures, list)
    assert failures[0]["detail"] == "GET /missing missing on provider breaks payment-svc"


async def test_notify_writes_a_file_without_a_webhook(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("QA_MCP_SLACK_WEBHOOK", raising=False)
    monkeypatch.delenv("QA_MCP_TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("QA_MCP_TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.delenv("QA_MCP_SMTP_HOST", raising=False)
    monkeypatch.delenv("QA_MCP_EMAIL_TO", raising=False)
    monkeypatch.setenv("QA_MCP_NOTIFY_DIR", str(tmp_path))
    result = await notify_run("run", "passed", "reports/run/report.md")
    assert result["posted"] is True
    assert result["channels"] == ["file"]
    assert (tmp_path / "run.txt").read_text(encoding="utf-8").startswith("qa-mcp run run passed")


async def test_notify_posts_the_summary(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("QA_MCP_NOTIFY_DIR", str(tmp_path))
    monkeypatch.setenv("QA_MCP_SLACK_WEBHOOK", "http://slack.test/hook")
    monkeypatch.setenv("QA_MCP_TELEGRAM_BOT_TOKEN", "token")
    monkeypatch.setenv("QA_MCP_TELEGRAM_CHAT_ID", "42")
    monkeypatch.setenv("QA_MCP_SMTP_HOST", "smtp.test")
    monkeypatch.setenv("QA_MCP_EMAIL_TO", "qa@example.com")
    sent: list[str] = []

    def _fake_email(text: str) -> None:
        sent.append(text)

    monkeypatch.setattr("qa_mcp.ext.notify._send_email", _fake_email)
    with respx.mock:
        slack = respx.post("http://slack.test/hook").mock(return_value=httpx.Response(200))
        telegram = respx.post("https://api.telegram.org/bottoken/sendMessage").mock(
            return_value=httpx.Response(200)
        )
        result = await notify_run("run", "failed", "reports/run/report.md")
    assert result["channels"] == ["file", "slack", "telegram", "email"]
    assert slack.called
    assert telegram.called
    assert sent and sent[0].startswith("qa-mcp run run failed")


async def test_security_check_flags_idor(tmp_path: Path) -> None:
    env = tmp_path / "env.yaml"
    env.write_text(
        "name: sec\nbase_urls: {order-svc: http://sec.test}\nconnections: {}\n"
        "security:\n"
        "  users:\n"
        "    a: {login: {call: 'POST /auth/login', body: {username: alice}}}\n"
        "    b: {login: {call: 'POST /auth/login', body: {username: bob}}}\n"
        "  idor_resources:\n"
        "    - {create: 'POST /orders', body: {event_id: 42, qty: 1},"
        " id_path: $.id, read: 'GET /orders/{id}'}\n"
        "  mass_assignment_fields: [role, is_admin, price]\n",
        encoding="utf-8",
    )
    owners: dict[int, str] = {}

    def login(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content)
        return httpx.Response(200, json={"access_token": f"user-{body['username']}"})

    def create(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content)
        if int(body.get("qty", 1)) < 1:
            return httpx.Response(422, json={"detail": "qty must be at least 1"})
        order_id = len(owners) + 1
        owners[order_id] = request.headers["authorization"]
        return httpx.Response(201, json={"id": order_id, "status": "created"})

    def fetch(request: httpx.Request) -> httpx.Response:
        if "authorization" not in request.headers:
            return httpx.Response(401, json={"detail": "unauthorized"})
        order_id = int(request.url.path.rsplit("/", 1)[-1])
        return httpx.Response(200, json={"id": order_id, "status": "created"})

    with respx.mock:
        respx.post("http://sec.test/auth/login").mock(side_effect=login)
        respx.post("http://sec.test/orders").mock(side_effect=create)
        respx.get(url__regex=r"http://sec\.test/orders/\d+").mock(side_effect=fetch)
        result = await run_security_checks("order-svc", str(env))
    checks = {item["check"] for item in result["failures"]}
    assert "idor" in checks
    assert "missing_auth" not in checks
    assert "mass_assignment" not in checks


def _completed(returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(args=["docker"], returncode=returncode, stdout="", stderr="")


async def test_inject_refuses_production(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = tmp_path / "prod.yaml"
    env.write_text(
        "name: prod\nis_production: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )

    def boom(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        raise AssertionError("docker was called")

    monkeypatch.setattr(subprocess, "run", boom)
    with pytest.raises(PermissionError, match="production"):
        await inject_failure(str(env), "pay", "stop", "1s")


async def test_inject_restores_after_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / "local.yaml"
    env.write_text(
        "name: local\nallow_chaos: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )
    calls: list[list[str]] = []

    def fake_run(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        return _completed()

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr("qa_mcp.ext.inject._arm_watchdog", lambda *_args: None)
    from qa_mcp.approvals import preapprove

    preapprove("inject_failure", f"{env}:box:stop:30s")
    task = asyncio.create_task(inject_failure(str(env), "box", "stop", "30s"))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert ["docker", "stop", "box"] in calls
    assert ["docker", "start", "box"] in calls


async def test_network_delay_reports_missing_tc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / "local.yaml"
    env.write_text(
        "name: local\nallow_chaos: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )

    def fake_run(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return _completed(returncode=1)

    monkeypatch.setattr(subprocess, "run", fake_run)
    from qa_mcp.approvals import preapprove

    preapprove("inject_failure", f"{env}:box:network_delay:1s")
    with pytest.raises(RuntimeError, match="tc"):
        await inject_failure(str(env), "box", "network_delay", "1s")


async def test_chaos_hook_refuses_production(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        raise AssertionError("docker was called")

    monkeypatch.setattr(subprocess, "run", boom)
    environment = Environment(
        name="prod",
        base_urls={"order-svc": "http://order.test"},
        connections={},
        is_production=True,
    )
    scenario = Scenario(
        scenario="chaos",
        steps=[Step(name="buy", call="GET /health", service="order-svc")],
        chaos=ChaosHook(
            at_step="buy", container="pay", action="stop", duration="1s", approved_by="qa"
        ),
    )
    result = await execute_scenario(scenario, environment, SecretResolver())
    assert result.ok is False
    assert "production" in result.steps[0].failures[0].detail


def test_gitwatch_names_the_consumer_of_a_breaking_event(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _write(repo, "services/order/asyncapi.yaml", OLD_ASYNC)
    _write(
        repo,
        "services/order/openapi.yaml",
        "openapi: 3.0.0\npaths:\n  /orders:\n    get: {summary: list}\n",
    )
    base = _commit(repo, "base")
    broken = _branch(repo, "event", base, "services/order/asyncapi.yaml", NEW_ASYNC)
    removed = _branch(
        repo, "http", base, "services/order/openapi.yaml", "openapi: 3.0.0\npaths: {}\n"
    )
    service_map = ServiceMap(
        services={
            "order-svc": ServiceEntry(paths=["services/order/**"], publishes=["order.created"]),
            "payment-svc": ServiceEntry(paths=["services/payment/**"], consumes=["order.created"]),
        }
    )
    event = classify_range(repo, service_map, base, broken)
    detail = event[0]["auto_changes"][0]["detail"]
    assert any("id" in item for item in detail["breaking"])
    assert detail["consumers"] == ["payment-svc"]
    http = classify_range(repo, service_map, base, removed)
    assert http[0]["auto_changes"][0]["detail"]["breaking"] == ["removed path /orders"]


async def test_failure_groups_pick_up_flaky_history(tmp_path: Path) -> None:
    store = Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}")
    await store.init()
    await store.create_run(
        "run", suite="s", env="local", total=2, triggered_by="test", git_sha="abc"
    )
    await store.add_scenario(
        scenario_id="run:0",
        run_id="run",
        scenario="buy",
        ok=True,
        duration_ms=1,
        worker="w",
        error=None,
        steps=[],
    )
    await store.add_scenario(
        scenario_id="run:1",
        run_id="run",
        scenario="buy",
        ok=False,
        duration_ms=1,
        worker="w",
        error="failed",
        steps=[],
    )
    groups = await attach_flaky(
        store, "run", [{"group_id": "g", "title": "buy", "count": 1, "scenarios": ["buy"]}]
    )
    assert groups[0]["flaky"] is True
    assert groups[0]["flip_rate"] == 0.5
