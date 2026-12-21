import time
from datetime import UTC, datetime

import httpx
import pytest

from qa_mcp.config.models import Environment, Step
from qa_mcp.runner.evidence import grade
from qa_mcp.runner.models import EffectReport, RedactedRequest, StepResult
from qa_mcp.runner.side_effects import Armed, collect_side_effects, evaluate
from qa_mcp.runner.step import execute_step
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.watchers.base import ChangeEvent, Cursor
from qa_mcp.watchers.hub import Hub


def env(db: str = "one") -> Environment:
    return Environment.model_validate(
        {
            "name": "test",
            "base_urls": {"svc": "http://test"},
            "connections": {"pg": {"kind": "postgres", "url": f"postgresql://localhost/{db}"}},
        }
    )


async def test_cache_isolation() -> None:
    hub = Hub()
    resolver = SecretResolver()
    one = await hub.open_postgres("pg", env(), resolver)
    two = await hub.open_postgres("pg", env("two"), resolver)
    assert one is not two and two.url.endswith("/two")
    assert one is await hub.open_postgres("pg", env(), resolver)
    assert one._logical_watcher().name == "pg"
    assert not one.install_triggers
    await hub.close()


@pytest.mark.parametrize(
    ("status", "expected", "verdict"),
    [
        (500, None, "FAIL"),
        (409, 409, "PASS"),
        (201, None, "PASS"),
    ],
)
async def test_default_status_and_sanitized_excerpts(
    status: int, expected: int | None, verdict: str
) -> None:
    payload = {"nested": [{"access_token": "never-print" + "x" * 3000}]}
    step = Step.model_validate(
        {"name": "x", "call": "POST /", "body": {"password": "pwd"}, "expect": {"status": expected}}
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(status, json=payload))
    ) as client:
        result = await execute_step(
            step, client=client, base_url="http://test", spec=None, secret=str, context={}
        )
    assert result.verdict == verdict
    assert "never-print" not in result.model_dump_json()
    assert result.request.body == {"password": "***"}
    if status == 201:
        grade(step, env().model_copy(update={"strict_evidence": True}), result)
        assert not result.ok and result.verdict == "NOT_VERIFIED"
        assert result.stages["final"] == "NOT_VERIFIED"


def test_exact_counts_are_not_deltas_and_unknown_is_not_absent() -> None:
    row = ChangeEvent(
        kind="db",
        source="pg",
        entity="public.seats",
        op="UPDATE",
        ts=datetime.now(UTC),
        before={"n": 3},
        after={"n": 1},
    )

    def check(count: int, delta: dict[str, int] | None = None):
        step = Step.model_validate(
            {
                "name": "x",
                "call": "POST /",
                "expect": {
                    "db": [
                        {
                            "table": "seats",
                            "source": "pg",
                            "op": "UPDATE",
                            "count": count,
                            "delta": delta or {},
                        }
                    ]
                },
            }
        )
        return evaluate(step, [row], "mine", {}, str, {})[0]

    assert check(0).unavailable and not check(0).met
    row.trace_id = "mine"
    assert not check(2).met
    assert check(1, {"n": -2}).met
    assert not check(1, {"n": 2}).met
    row.trace_id = "other"
    assert check(0).met


@pytest.mark.parametrize("mode", ["late", "error", "absent"])
async def test_zero_count_needs_a_complete_window(mode: str) -> None:
    class Reader:
        name = "pg"
        calls = 0

        async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
            self.calls += 1
            if mode == "error" and self.calls == 1:
                raise RuntimeError("read failed")
            if mode == "late" and self.calls >= 3:
                return [
                    ChangeEvent(
                        source="pg",
                        kind="db",
                        entity="orders",
                        op="INSERT",
                        ts=until,
                        trace_id="test",
                    )
                ]
            return []

    reader = Reader()
    armed = Armed([(reader, Cursor(watcher="pg"))], time.time(), None, [])
    step = Step.model_validate(
        {
            "name": "x",
            "call": "POST /",
            "expect": {"db": [{"table": "orders", "source": "pg", "op": "INSERT", "count": 0}]},
        }
    )
    result = StepResult(
        name="x", ok=True, trace_id="test", request=RedactedRequest(method="POST", url="/")
    )
    from qa_mcp.runner.waits import WITHIN_SCALE

    token = WITHIN_SCALE.set(0.14)
    try:
        await collect_side_effects(armed, step, result, env(), {}, str)
    finally:
        WITHIN_SCALE.reset(token)
    assert reader.calls >= 3
    assert result.verdict == {"late": "FAIL", "error": "INFRA_ERROR", "absent": "PASS"}[mode]


def test_kafka_group_offsets_do_not_bleed() -> None:
    step = Step.model_validate(
        {
            "name": "x",
            "call": "POST /",
            "expect": {
                "kafka": [{"topic": "created", "consumed_by": group} for group in ("a", "b")]
            },
        }
    )
    event = ChangeEvent(
        source="bus",
        kind="kafka",
        entity="created",
        op="publish",
        ts=datetime.now(UTC),
        trace_id="t",
        raw={"partition": 0, "offset": 4},
    )
    reports = evaluate(step, [event], "t", {}, str, {}, by_group={"a": {("created", 0): 5}})
    assert reports[0].met and not reports[2].met


def _change(op: str, before: dict[str, object], after: dict[str, object] | None) -> ChangeEvent:
    return ChangeEvent(
        source="pg",
        kind="db",
        entity="public.seats",
        op=op,
        before=before,
        after=after,
        ts=datetime.now(UTC),
        trace_id="t1",
    )


def _db_report(expect: dict[str, object], event: ChangeEvent) -> EffectReport:
    from qa_mcp.config.models import DbExpect
    from qa_mcp.runner.side_effects import _db

    spec = DbExpect.model_validate({"source": "pg", "table": "seats", **expect})
    return _db(spec, [event], "t1", {}, lambda alias: alias)


def test_delta_without_an_old_value_is_unverified_not_failed() -> None:
    after: dict[str, object] = {"event_id": 42, "available": 98}
    expect: dict[str, object] = {"op": "UPDATE", "delta": {"available": -2}}
    pk_only = _db_report(expect, _change("UPDATE", {"event_id": 42}, after))
    assert not pk_only.met and "REPLICA IDENTITY FULL" in pk_only.unavailable
    full = _change("UPDATE", {"event_id": 42, "available": 100}, after)
    assert _db_report(expect, full).met
    wrong = _db_report({"op": "UPDATE", "delta": {"available": -3}}, full)
    assert not wrong.met and not wrong.unavailable
    typo = _db_report({"op": "UPDATE", "delta": {"availble": -2}}, full)
    assert not typo.met and not typo.unavailable
    count = _db_report({**expect, "count": 5}, _change("UPDATE", {"event_id": 42}, after))
    assert not count.met and not count.unavailable


def test_absent_delete_is_unverified_when_the_old_row_is_only_a_key() -> None:
    expect: dict[str, object] = {"op": "DELETE", "count": 0, "match": {"status": "paid"}}
    hidden = _db_report(expect, _change("DELETE", {"event_id": 42}, None))
    assert not hidden.met and "status" in hidden.unavailable
    other = _db_report(
        {**expect, "match": {"event_id": 7, "status": "paid"}},
        _change("DELETE", {"event_id": 42}, None),
    )
    assert other.met  # the key we do have rules this row out
