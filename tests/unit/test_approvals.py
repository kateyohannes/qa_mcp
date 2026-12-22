"""Baselines, map patches, and fault injection do nothing until a person approves."""

import inspect
from pathlib import Path

import pytest
from typer.testing import CliRunner

from qa_mcp.approvals import approve_sync, consume_sync, preapprove, request_sync
from qa_mcp.cli import app
from qa_mcp.ext.inject import inject_failure
from qa_mcp.gitwatch.patch import apply_map_patch


def test_no_tool_accepts_approved_by_or_confirm() -> None:
    import qa_mcp.server as server

    for name, fn in inspect.getmembers(server, inspect.isfunction):
        if fn.__module__ != "qa_mcp.server":
            continue
        params = inspect.signature(fn).parameters
        assert "approved_by" not in params, name
        assert "confirm" not in params, name


def test_approval_is_single_use_and_bound_to_its_target() -> None:
    first = request_sync("apply_map_patch", "patch-a")
    approve_sync(str(first["approval_id"]), str(first["code"]), "sam")
    assert consume_sync("apply_map_patch", "patch-b") is None
    assert consume_sync("apply_map_patch", "patch-a") == "sam"
    with pytest.raises(PermissionError, match="used"):
        consume_sync("apply_map_patch", "patch-a")


def test_expired_approval_is_refused() -> None:
    pending = request_sync("set_baseline", "run")
    approve_sync(str(pending["approval_id"]), str(pending["code"]), "sam")
    from qa_mcp.approvals import _connect

    with _connect() as conn:
        conn.execute(
            "UPDATE approvals SET expires_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
            (pending["approval_id"],),
        )
    with pytest.raises(PermissionError, match="expired"):
        consume_sync("set_baseline", "run")


def test_cli_approve_refuses_a_non_tty() -> None:
    pending = request_sync("inject_failure", "local:box:stop:1s")
    result = CliRunner().invoke(app, ["approve", str(pending["approval_id"])])
    assert result.exit_code == 2
    with pytest.raises(PermissionError, match="unknown"):
        approve_sync("missing", "AAAA-BBB", "sam")


async def test_inject_does_nothing_until_approved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / "local.yaml"
    env.write_text(
        "name: local\nallow_chaos: true\n"
        "base_urls: {order-svc: http://order.test}\nconnections: {}\n",
        encoding="utf-8",
    )

    def boom(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("docker was called")

    monkeypatch.setattr("qa_mcp.ext.inject.subprocess.run", boom)
    waiting = await inject_failure(str(env), "box", "stop", "1s")
    assert waiting["status"] == "approval_required"
    assert "code" not in waiting
    preapprove("inject_failure", f"{env}:box:stop:1s")
    monkeypatch.setattr(
        "qa_mcp.ext.inject.subprocess.run",
        lambda *_args, **_kwargs: __import__("subprocess").CompletedProcess(["docker"], 0, "", ""),
    )
    monkeypatch.setattr("qa_mcp.ext.inject._arm_watchdog", lambda *_args: None)
    done = await inject_failure(str(env), "box", "stop", "1s")
    assert done["ok"] is True
    again = await inject_failure(str(env), "box", "stop", "1s")
    assert again["ok"] is False
    assert "used" in str(again["error"])


def test_patch_approval_does_not_apply_a_different_patch(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess_map = repo / "service-map.yaml"
    subprocess_map.write_text(
        "schema_version: 1\nservices:\n  order-svc:\n    publishes: [order.created]\n",
        encoding="utf-8",
    )
    from qa_mcp.gitwatch.patch import propose_map_patch

    first = propose_map_patch(
        "order-svc",
        [{"op": "replace", "path": "/services/order-svc/publishes/0", "value": "a"}],
        "a",
        map_path=str(subprocess_map),
    )
    second = propose_map_patch(
        "order-svc",
        [{"op": "replace", "path": "/services/order-svc/publishes/0", "value": "b"}],
        "b",
        map_path=str(subprocess_map),
    )
    preapprove("apply_map_patch", str(first["patch_id"]))
    waiting = apply_map_patch(str(second["patch_id"]))
    assert waiting["status"] == "approval_required"
    assert "code" not in waiting
    saved = subprocess_map.read_text(encoding="utf-8")
    assert "order.created" in saved


def test_a_plain_terminal_finds_another_projects_approval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The server is registered with QA_MCP_CONFIG_ROOTS, so its store is per project. The person
    # approving has a terminal without that variable.
    from qa_mcp.approvals import find_sync

    project = tmp_path / "shop" / "qa"
    project.mkdir(parents=True)
    home = tmp_path / "home"
    monkeypatch.delenv("QA_MCP_REPORTS")
    monkeypatch.setenv("QA_MCP_HOME", str(home))
    monkeypatch.setattr("qa_mcp.paths._install_home", lambda: home)
    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(project))
    asked = request_sync("set_baseline", "run-1")

    monkeypatch.delenv("QA_MCP_CONFIG_ROOTS")
    [(store, row)] = find_sync()
    assert "projects" in store.parts
    assert row["code"] == asked["code"]
    assert find_sync("0" * 32) == []
    approve_sync(str(asked["approval_id"]), row["code"], "sam", store)
    assert find_sync() == []

    monkeypatch.setenv("QA_MCP_CONFIG_ROOTS", str(project))
    assert consume_sync("set_baseline", "run-1") == "sam"
