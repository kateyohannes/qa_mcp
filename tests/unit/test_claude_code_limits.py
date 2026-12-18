"""Claude Code limits: waiting for long runs, extra config roots, and the auto queue."""

import asyncio
from pathlib import Path

import pytest

from qa_mcp.engine.queue import InProcessQueue, _probes, queue_for, queue_mode
from qa_mcp.engine.runs import Engine
from qa_mcp.runner.models import RedactedRequest, ScenarioResult, StepResult
from qa_mcp.store.db import Store

# -- auto queue ---------------------------------------------------------------------------


def test_forced_queue_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_QUEUE", "memory")
    assert queue_mode() == "memory"
    assert isinstance(queue_for("a" * 32), InProcessQueue)
    monkeypatch.setenv("QA_MCP_QUEUE", "redis")
    assert queue_mode() == "redis"


def test_auto_falls_back_to_memory_when_redis_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_QUEUE", "auto")
    monkeypatch.setenv("QA_MCP_REDIS", "redis://127.0.0.1:1/0")
    _probes.clear()
    assert queue_mode() == "memory"
    assert isinstance(queue_for("b" * 32), InProcessQueue)


def test_auto_uses_redis_when_it_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    import qa_mcp.engine.queue as queue_module

    monkeypatch.setenv("QA_MCP_QUEUE", "auto")
    monkeypatch.setenv("QA_MCP_REDIS", "redis://fake:6379/0")
    _probes.clear()
    monkeypatch.setattr(queue_module, "_redis_answers", lambda url: True)
    assert queue_mode() == "redis"


def test_external_workers_always_need_redis(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QA_MCP_QUEUE", "auto")
    monkeypatch.setenv("QA_MCP_EXECUTION", "external")
    assert queue_mode() == "redis"


# -- config roots -------------------------------------------------------------------------


def _project(root: Path) -> Path:
    (root / "environments").mkdir(parents=True)
    (root / "scenarios").mkdir()
    (root / "suites").mkdir()
    (root / "environments" / "shop-staging.yaml").write_text(
        "name: shop-staging\nbase_urls: {shop: http://shop.test}\nconnections: {}\n"
    )
    (root / "scenarios" / "checkout.yaml").write_text(
        "scenario: checkout\ntags: [smoke]\nsteps:\n"
        "  - {name: ping, call: GET /health, service: shop}\n"
    )
    (root / "suites" / "shop-smoke.yaml").write_text(
        "suite: shop-smoke\ninclude: {paths: ['scenarios/*.yaml']}\n"
    )
    (root / "service-map.yaml").write_text(
        "schema_version: 2\nservices:\n  shop:\n    routes:\n      'POST /cart':\n"
        "        writes: [{source: db, table: carts, key: {id: '$.response.id'}}]\n"
    )
    return root


def test_config_roots_load_everything_by_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qa_mcp.config.load import load_environment, load_scenario
    from qa_mcp.engine.suite import expand_suite, load_suite
    from qa_mcp.journey.run import load_map

    root = _project(tmp_path / "ecommerce")
    monkeypatch.setenv("QA_MCP_SANDBOX_ROOTS", "")
    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(root))
    assert load_environment("shop-staging").name == "shop-staging"
    assert load_scenario("checkout").scenario == "checkout"
    assert load_scenario("scenarios/checkout.yaml").scenario == "checkout"
    spec, path = load_suite("shop-smoke")
    assert [p.name for p in expand_suite(spec, path)] == ["checkout.yaml"]
    assert "POST /cart" in load_map(None).services["shop"].routes


def test_config_roots_do_not_open_other_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from qa_mcp.config.load import load_environment, load_scenario

    root = _project(tmp_path / "ecommerce")
    outside = tmp_path / "outside.yaml"
    outside.write_text("scenario: x\nsteps: []\n")
    monkeypatch.setenv("QA_MCP_SANDBOX_ROOTS", "")
    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(root))
    with pytest.raises(ValueError):
        load_scenario(str(outside))
    with pytest.raises(ValueError):
        load_scenario("../outside.yaml")
    with pytest.raises((ValueError, FileNotFoundError)):
        load_environment("/etc/passwd")


def test_too_broad_or_missing_roots_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    from qa_mcp.paths import config_roots

    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(Path.home()))
    with pytest.raises(ValueError, match="too broad"):
        config_roots()
    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", "/no/such/dir")
    with pytest.raises(ValueError, match="not a directory"):
        config_roots()


# -- waiting for long runs ----------------------------------------------------------------


def _ok(name: str) -> ScenarioResult:
    return ScenarioResult(
        scenario=name,
        ok=True,
        duration_ms=1,
        steps=[
            StepResult(
                name="ping",
                ok=True,
                status=200,
                request=RedactedRequest(method="GET", url="http://x/"),
            )
        ],
    )


async def test_wait_until_done_reports_progress_and_finishes(tmp_path: Path) -> None:
    for index in range(4):
        folder = tmp_path / "scenarios"
        folder.mkdir(exist_ok=True)
        (folder / f"s{index}.yaml").write_text(
            f"scenario: s{index}\nsteps:\n  - {{name: ping, call: GET /health, service: svc}}\n"
        )
    (tmp_path / "suite.yaml").write_text(
        "suite: d\ninclude: {paths: ['scenarios/*.yaml']}\nconcurrency: 1\n"
    )
    env = tmp_path / "env.yaml"
    env.write_text("name: lab\nbase_urls: {svc: http://svc.test}\nconnections: {}\n")

    async def runner(scenario: object, environment: object, resolver: object) -> ScenarioResult:
        await asyncio.sleep(0.05)
        return _ok(getattr(scenario, "scenario", "s"))

    engine = Engine(Store(f"sqlite+aiosqlite:///{tmp_path / 'qa.db'}"), runner=runner)
    started = await engine.start(str(tmp_path / "suite.yaml"), str(env), "test")
    assert started["queue"] == "memory"
    seen: list[int] = []

    async def progress(snapshot: dict[str, object]) -> None:
        seen.append(int(snapshot["done"]))  # type: ignore[call-overload]

    early = await engine.wait_until_done(started["run_id"], 0.01, on_progress=progress)
    assert early["finished"] is False
    done = await engine.wait_until_done(started["run_id"], 10, on_progress=progress)
    assert done["finished"] is True and done["status"] == "passed" and done["done"] == 4
    assert seen and seen[-1] == 4 and seen == sorted(seen)


async def test_wait_for_run_tool_caps_timeout_and_validates_ids() -> None:
    from qa_mcp.server import wait_for_run

    refused = await wait_for_run("../../x", 1)
    assert refused["ok"] is False
