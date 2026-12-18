"""Phase 6: map rules, diff classification, and the approval gate."""

from datetime import UTC, datetime
from pathlib import Path

import yaml

from qa_mcp.config.models import ServiceMap, Step
from qa_mcp.config.validate import validate_service_map_text
from qa_mcp.discovery.scan import scan_repo
from qa_mcp.gitwatch.classify import classify_range, endpoint_diff, env_names, infra_diff
from qa_mcp.gitwatch.patch import apply_map_patch, propose_map_patch
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.spec.asyncapi import load_asyncapi
from qa_mcp.watchers.base import ChangeEvent
from tests.fixtures.repo_factory import build_repo

ROOT = Path(__file__).resolve().parents[2]


def test_service_map_rejects_a_raw_secret_and_an_orphan_topic() -> None:
    secret = """
services:
  order-svc:
    secrets: {db_password: super-secret-value}
"""
    orphan = """
services:
  order-svc:
    consumes: [payment.completed]
"""
    overlap = """
services:
  order-svc: {paths: ["services/order/**"]}
  billing-svc: {paths: ["services/order/api/**"]}
"""
    assert validate_service_map_text(secret)["ok"] is False
    assert validate_service_map_text(orphan)["ok"] is False
    assert validate_service_map_text(overlap)["ok"] is False
    assert validate_service_map_text(
        (ROOT / "examples/service-map.yaml").read_text(encoding="utf-8")
    ) == {"ok": True}


def test_classification_table(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    commits = build_repo(repo)
    service_map = _map(repo)

    readme = _one(repo, service_map, commits, "readme", "order-svc")
    assert readme["skipped"] == 1
    assert readme["ai_review_items"] == []

    opened = _one(repo, service_map, commits, "openapi", "order-svc")
    assert opened["auto_changes"][0]["action"] == "auto_openapi"
    assert opened["auto_changes"][0]["detail"]["added"] == ["POST /orders"]

    migrated = _one(repo, service_map, commits, "migration", "order-svc")
    assert migrated["auto_changes"][0]["action"] == "auto_migration"
    assert migrated["auto_changes"][0]["detail"]["tables_added"] == ["tickets"]

    renamed = _one(repo, service_map, commits, "topic", "order-svc")
    hunks = renamed["ai_review_items"][0]["hunks"]
    assert "order.created" in hunks
    assert "order.placed" in hunks

    library = classify_range(repo, service_map, commits["base"], commits["library"])
    touched = {
        item["service"]
        for item in library
        if "libs/kafka-client/Client.java" in item["touched"]
    }
    assert touched == {"order-svc", "payment-svc"}

    moved = _one(repo, service_map, commits, "rename", "order-svc")
    assert moved["renames"] == [
        {"old": "services/order/Note.java", "new": "services/order/Moved.java"}
    ]


def test_topic_rename_patch_waits_for_approval(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    commits = build_repo(repo)
    patch = [
        {"op": "replace", "path": "/services/order-svc/publishes/0", "value": "order.placed"},
        {"op": "replace", "path": "/services/payment-svc/consumes/0", "value": "order.placed"},
    ]
    proposed = propose_map_patch(
        "order-svc",
        patch,
        "topic was renamed in the listener",
        map_path=str(repo / "service-map.yaml"),
        sha=commits["topic"],
    )
    assert proposed["ok"] is True
    assert "order.placed" in proposed["diff"]
    waiting = apply_map_patch(proposed["patch_id"])
    assert waiting["status"] == "approval_required"
    from qa_mcp.approvals import preapprove

    preapprove("apply_map_patch", proposed["patch_id"], "sam")
    applied = apply_map_patch(proposed["patch_id"])
    assert applied["ok"] is True
    saved = yaml.safe_load((repo / "service-map.yaml").read_text(encoding="utf-8"))
    assert saved["services"]["order-svc"]["publishes"] == ["order.placed"]
    assert saved["services"]["order-svc"]["last_analyzed_sha"] == commits["topic"]
    assert "service-map: order-svc" in _log(repo)


def test_raw_secret_patch_is_rejected(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    build_repo(repo)
    rejected = propose_map_patch(
        "order-svc",
        [
            {
                "op": "add",
                "path": "/services/order-svc/secrets/db_password",
                "value": "plaintext-secret",
            }
        ],
        "no",
        map_path=str(repo / "service-map.yaml"),
    )
    assert rejected["ok"] is False


def test_scan_returns_a_wiring_snippet(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    build_repo(repo)
    scanned = scan_repo(str(repo), "services/order/**")
    hits = [hit for hit in scanned["hits"] if hit["kind"] == "kafka"]
    assert hits
    assert "KafkaListener" in hits[0]["snippet"]
    assert hits[0]["line"] > 0


def test_asyncapi_schema_gates_the_kafka_expectation(tmp_path: Path) -> None:
    source = tmp_path / "asyncapi.yaml"
    source.write_text(
        "asyncapi: '2.6.0'\nchannels:\n  order.created:\n"
        "    publish:\n      message:\n        payload:\n"
        "          type: object\n          required: [id]\n"
        "          properties:\n            id: {type: integer}\n",
        encoding="utf-8",
    )
    loaded = load_asyncapi("order-svc", str(source))
    assert loaded["publishes"] == ["order.created"]
    step = Step.model_validate(
        {
            "name": "buy",
            "call": "POST /orders",
            "expect": {"kafka": [{"topic": "order.created", "schema": True}]},
        }
    )
    good = _event({"id": 7})
    bad = _event({"name": "x"})
    offsets = {("order.created", 0): 4}
    assert evaluate(step, [good], "abc", {}, lambda _name: "", offsets)[0].met is True
    assert evaluate(step, [bad], "abc", {}, lambda _name: "", offsets)[0].met is False


def test_openapi_env_and_infra_handlers() -> None:
    assert endpoint_diff("paths: {/a: {get: {summary: a}}}", "paths: {/a: {post: {summary: b}}}")[
        "added"
    ] == ["POST /a"]
    assert env_names("KEEP=1\n", "KEEP=1\nNEW_NAME=1\n") == {"added": ["NEW_NAME"], "removed": []}
    old = "services:\n  pay: {ports: ['8002:8002'], healthcheck: {test: ['CMD', 'true']}}\n"
    new = "services:\n  pay: {ports: ['8003:8002'], healthcheck: {test: ['CMD', 'true']}}\n"
    assert infra_diff(old, new)["ports_changed"] == ["pay"]


def _map(repo: Path) -> ServiceMap:
    return ServiceMap.model_validate(yaml.safe_load((repo / "service-map.yaml").read_text()))


def _one(
    repo: Path,
    service_map: ServiceMap,
    commits: dict[str, str],
    name: str,
    service: str,
) -> dict[str, object]:
    found = classify_range(repo, service_map, commits["base"], commits[name])
    return next(item for item in found if item["service"] == service)


def _event(payload: dict[str, object]) -> ChangeEvent:
    return ChangeEvent(
        source="kafka",
        kind="kafka",
        entity="order.created",
        op="publish",
        after=payload,
        ts=datetime.now(UTC),
        trace_id="abc",
        raw={"partition": 0, "offset": 3},
    )


def _log(repo: Path) -> str:
    import subprocess

    return subprocess.check_output(
        ["git", "-C", str(repo), "log", "-1", "--format=%s"], text=True
    )
