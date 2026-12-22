"""Production may be inspected. Writes, fuzzing, load, and chaos stay off."""

import inspect
from pathlib import Path

import pytest
from typer.testing import CliRunner

from qa_mcp.cli import app
from qa_mcp.config.models import Environment, Scenario, Step
from qa_mcp.policy import TOOL_ACTIONS, Action, require, scenario_action
from qa_mcp.server import inject_failure, run_load_test, run_schemathesis, run_security_checks


def _prod(**extra: object) -> Environment:
    return Environment.model_validate(
        {
            "name": "prod",
            "base_urls": {"order-svc": "http://order.test"},
            "connections": {},
            "is_production": True,
            **extra,
        }
    )


def test_registry_lists_every_env_tool() -> None:
    import qa_mcp.server as server

    for name, fn in inspect.getmembers(server, inspect.isfunction):
        if fn.__module__ != "qa_mcp.server" or name.startswith("_"):
            continue
        if "env" not in inspect.signature(fn).parameters:
            continue
        assert name in TOOL_ACTIONS


def test_production_refuses_everything_except_introspection() -> None:
    prod = _prod()
    require(prod, Action.INTROSPECT)
    for action in Action:
        if action is Action.INTROSPECT:
            continue
        with pytest.raises(PermissionError, match="production"):
            require(prod, action)


def test_production_reads_are_opt_in_and_posts_stay_refused() -> None:
    readable = _prod(allow_production_reads=True)
    require(readable, Action.READ_REQUESTS)
    with pytest.raises(PermissionError, match="production"):
        require(readable, Action.WRITE_REQUESTS)
    get_only = Scenario(
        scenario="read",
        steps=[Step(name="ping", call="GET /health")],
    )
    post = Scenario(
        scenario="write",
        steps=[Step(name="buy", call="POST /orders")],
    )
    assert scenario_action(get_only) is Action.READ_REQUESTS
    assert scenario_action(post) is Action.WRITE_REQUESTS


async def test_non_introspect_tools_refuse_production(tmp_path: Path) -> None:
    env = tmp_path / "prod.yaml"
    env.write_text(
        "name: prod\nis_production: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )
    name = str(env)
    results = [
        await run_load_test("purchase_ramp", name),
        await run_schemathesis("order-svc", name),
        await run_security_checks("order-svc", name),
        await inject_failure(name, "pay", "stop", "1s"),
    ]
    for result in results:
        assert result["ok"] is False
        assert "production" in str(result["error"])


def test_cli_refuses_a_production_write_suite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QA_MCP_DB", f"sqlite+aiosqlite:///{tmp_path / 'cli.db'}")
    import qa_mcp.engine.runs as runs

    runs._engine = None
    (tmp_path / "buy.yaml").write_text(
        "scenario: buy\nsteps:\n  - {name: buy, call: 'POST /orders', service: order-svc}\n",
        encoding="utf-8",
    )
    (tmp_path / "suite.yaml").write_text(
        "suite: writes\ninclude:\n  paths: ['buy.yaml']\n",
        encoding="utf-8",
    )
    (tmp_path / "prod.yaml").write_text(
        "name: prod\nis_production: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )
    result = CliRunner().invoke(
        app,
        [
            "run",
            "--suite",
            str(tmp_path / "suite.yaml"),
            "--env",
            str(tmp_path / "prod.yaml"),
        ],
    )
    assert result.exit_code == 2
    runs._engine = None


@pytest.mark.parametrize(
    ("method", "expected"),
    [
        ("GET", Action.READ_REQUESTS),
        ("head", Action.READ_REQUESTS),
        ("DELETE", Action.WRITE_REQUESTS),
        ("POST", Action.WRITE_REQUESTS),
    ],
)
def test_http_probe_methods_decide_the_action_too(method: str, expected: Action) -> None:
    step = {
        "name": "ping",
        "call": "GET /health",
        "expect": {
            "probe": [{"name": "p", "connection": "es", "http": {"method": method, "path": "/x"}}]
        },
    }
    in_steps = Scenario.model_validate({"scenario": "s", "steps": [step]})
    in_teardown = Scenario.model_validate(
        {"scenario": "s", "steps": [{"name": "a", "call": "GET /a"}], "teardown": [step]}
    )
    assert scenario_action(in_steps) is expected
    assert scenario_action(in_teardown) is expected
