"""Phase 4: signatures ignore ids, groups collapse, and evidence stays bounded."""

from qa_mcp.analysis.evidence import bound_evidence, cap_logs, run_summary
from qa_mcp.analysis.grouping import failure_signature, group_failures, normalize


def test_purchase_suite_includes_the_flow() -> None:
    from qa_mcp.engine.suite import expand_suite, load_suite

    spec, path = load_suite("purchase")
    names = {item.name for item in expand_suite(spec, path)}
    assert names == {
        "ticket_purchase.yaml",
        "ticket_invalid.yaml",
        "ticket_sold_out.yaml",
        "ticket_duplicate.yaml",
    }


def test_normalize_ignores_ids_and_timestamps() -> None:
    left = "order 123e4567-e89b-12d3-a456-426614174000 failed at 2026-12-17T16:47:05Z offset 99"
    right = "order aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee failed at 2026-01-02T03:04:05Z offset 7"
    assert normalize(left) == normalize(right)
    assert failure_signature("buy", "effect", "orders", left) == failure_signature(
        "buy", "effect", "orders", right
    )


def test_grouping_collapses_identical_failures() -> None:
    records = [
        {
            "step": "buy",
            "kind": "effect",
            "entity": "order.created",
            "message": f"kafka order.created not consumed id {index}",
            "scenario": f"ticket_{index}",
            "evidence_id": f"e{index}",
        }
        for index in range(47)
    ]
    records.extend(
        {
            "step": "buy",
            "kind": "schema",
            "entity": "id",
            "message": "response field id missing",
            "scenario": f"other_{index}",
            "evidence_id": f"o{index}",
        }
        for index in range(3)
    )
    groups = group_failures(records)
    assert len(groups) == 2
    counts = sorted(int(group["count"]) for group in groups)
    assert counts == [3, 47]
    kafka = next(group for group in groups if "kafka" in str(group["title"]))
    assert len(kafka["example_evidence_ids"]) == 3
    assert len(kafka["scenarios"]) == 47


def test_log_cap_marks_truncation() -> None:
    line = "ERROR " + ("x" * 200)
    logs, truncated = cap_logs({"payment-svc": [line] * 20_000})
    assert truncated is True
    assert len(logs["payment-svc"]) == 50
    assert all(len(item) <= 500 for item in logs["payment-svc"])
    assert sum(len(item) for item in logs["payment-svc"]) < 10_000_000


def test_evidence_and_summary_stay_under_their_limits() -> None:
    huge = {"payment-svc": ["ERROR boom"] * 5000}
    capped, truncated = cap_logs(huge)
    payload = {
        "scenario": "ticket",
        "step": "buy",
        "logs": capped,
        "trace": {"spans": [{"service": "order-svc"}] * 100},
        "infra": {"payment-svc": {"health": "ok"}},
        "failures": [{"kind": "effect", "detail": "x" * 1000}],
        "truncated": truncated,
    }
    bounded = bound_evidence(payload, "reports/run/evidence/1.json", limit=2048)
    assert len(__import__("json").dumps(bounded)) <= 8192
    assert bounded["truncated"] is True
    assert bounded["full"] == "reports/run/evidence/1.json"
    summary = run_summary(
        {
            "run_id": "run",
            "status": "failed",
            "passed": 0,
            "total": 50,
            "elapsed_s": 12,
            "scenarios": [
                {
                    "scenario": f"ticket_{index}",
                    "steps": [{"name": "buy", "elapsed_ms": index, "ok": False}],
                }
                for index in range(40)
            ],
        },
        [{"group_id": str(index), "title": "t" * 200, "count": 1} for index in range(30)],
    )
    assert len(__import__("json").dumps(summary)) <= 2048 or summary["truncated"] is True
