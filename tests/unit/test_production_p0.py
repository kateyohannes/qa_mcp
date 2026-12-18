"""Production readiness P0: a problem in qa-mcp or the environment is reported as `infra`,
never as a failed expectation (docs/14-production-readiness.md)."""

import asyncio
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from qa_mcp.analysis.evidence import _entity
from qa_mcp.config.models import Environment, Expect, Step
from qa_mcp.engine.runs import _first_error, is_infra
from qa_mcp.reports.render import junit_xml
from qa_mcp.runner import infra
from qa_mcp.runner.models import RedactedRequest, StepResult
from qa_mcp.runner.side_effects import Armed, collect_side_effects
from qa_mcp.watchers.base import ChangeEvent, Cursor
from qa_mcp.watchers.health import Health, coverage, supervise, supervise_thread
from qa_mcp.watchers.hub import Hub
from qa_mcp.watchers.ring import Ring, ring_size

TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"


def _event(topic: str, offset: int = 0) -> ChangeEvent:
    return ChangeEvent(
        source="kafka_main",
        kind="kafka",
        entity=topic,
        op="publish",
        ts=datetime.now(UTC),
        trace_id=TRACE,
        raw={"partition": 0, "offset": offset},
    )


class KafkaFake:
    """Named Kafka* so runner/infra.py maps it to the `kafka` family."""

    name = "kafka_main"

    def __init__(self, events: list[ChangeEvent] | None = None, fail: bool = False) -> None:
        self.ring = Ring(maxlen=5)
        self.health = Health("kafka:kafka_main")
        for event in events or []:
            self.ring.append(event)
        self.fail = fail
        self.offsets: dict[tuple[str, int], int] = {}
        self.offset_error: str | None = None

    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]:
        if self.fail:
            raise ConnectionError("broker down")
        return self.ring.since(int(cursor.position.get("seq") or 0))

    async def committed(self, group: str) -> dict[tuple[str, int], int]:
        return self.offsets

    async def committed_checked(self, group: str) -> tuple[dict[tuple[str, int], int], str | None]:
        return ({}, self.offset_error) if self.offset_error else (self.offsets, None)


def _env() -> Environment:
    return Environment.model_validate({"name": "t", "base_urls": {}, "connections": {}})


def _step(**kafka: object) -> Step:
    kafka.setdefault("within", "0.3s")
    return Step(name="s", call="POST /x", expect=Expect.model_validate({"kafka": [kafka]}))


async def _collect(fake: KafkaFake, step: Step, seq: int = 0) -> StepResult:
    armed = Armed(
        cursors=[(fake, Cursor(watcher="kafka_main", position={"seq": seq}))],
        since=time.time() - 1,
        kafka=fake,  # type: ignore[arg-type]
        logs=[],
    )
    result = StepResult(
        name="s", ok=True, trace_id=TRACE, request=RedactedRequest(method="POST", url="/x")
    )
    await collect_side_effects(armed, step, result, _env(), {}, str)
    return result


# --- unchanged behaviour ---------------------------------------------------------------


async def test_missing_event_on_a_healthy_watcher_is_still_a_failure() -> None:
    result = await _collect(KafkaFake(), _step(topic="order.created"))
    assert [f.kind for f in result.failures] == ["effect"]


async def test_dead_letter_hit_stays_a_real_failure_even_during_a_gap() -> None:
    fake = KafkaFake([_event("order.created"), _event("order.created.dlq", 1)])
    fake.health.down("blip")
    fake.health.up()
    result = await _collect(fake, _step(topic="order.created"))
    kinds = {f.detail.split(" not")[0]: f.kind for f in result.failures}
    assert kinds["kafka order.created dlq"] == "effect"


# --- infra instead of failure ------------------------------------------------------------


async def test_collect_error_is_infra() -> None:
    result = await _collect(KafkaFake(fail=True), _step(topic="order.created"))
    assert [f.kind for f in result.failures] == ["infra"]
    assert "broker down" in result.failures[0].detail
    assert result.ok is False


async def test_disconnect_during_the_window_is_infra() -> None:
    fake = KafkaFake()
    fake.health.down("connection reset")
    result = await _collect(fake, _step(topic="order.created"))
    assert [f.kind for f in result.failures] == ["infra"]
    assert "disconnected" in result.failures[0].detail


async def test_buffer_overflow_is_infra() -> None:
    fake = KafkaFake([_event("noise", n) for n in range(8)])  # ring of 5 keeps seq 4..8
    result = await _collect(fake, _step(topic="order.created"), seq=1)
    assert [f.kind for f in result.failures] == ["infra"]
    assert "overflowed" in result.failures[0].detail


async def test_unreadable_consumer_offsets_are_infra_not_not_consumed() -> None:
    fake = KafkaFake([_event("order.created")])
    fake.offset_error = "could not read committed offsets of group pay: timeout"
    result = await _collect(fake, _step(topic="order.created", consumed_by="pay"))
    assert [f.kind for f in result.failures] == ["infra"]
    fake.offset_error = None
    fake.offsets = {("order.created", 0): 1}
    assert (await _collect(fake, _step(topic="order.created", consumed_by="pay"))).ok


def test_arm_errors_are_classified() -> None:
    assert infra.kind_for(RuntimeError("watcher arm failed: x").with_traceback(None)) == "infra"
    wrapped = RuntimeError("watcher arm failed: bad")
    wrapped.__cause__ = ValueError("`database` applies to postgres")
    assert infra.kind_for(wrapped) == "error"
    config = RuntimeError("arm")
    config.__cause__ = KeyError("pg_missing")
    assert infra.kind_for(config) == "error"
    assert infra.kind_for(ConnectionRefusedError()) == "infra"
    assert infra.kind_for(TimeoutError()) == "infra"


def test_coverage_routes_problems_to_the_right_expectations() -> None:
    found = infra.Coverage({"pg_main": "pg down", "kafka consumed_by pay": "offsets"})
    assert found.for_label("pg_main orders INSERT") == "pg down"
    assert found.for_label("pg_other orders INSERT") is None
    assert found.for_label("kafka t consumed_by pay") == "offsets"
    assert found.for_label("kafka t") is None
    assert found.for_hop("db", "kafka", "pg_main", None) == "pg down"
    assert found.for_hop("consume", "kafka", None, "pay") == "offsets"
    assert found.for_hop("publish", "kafka", None, None) is None


# --- run status, reports, evidence ------------------------------------------------------


def test_only_infra_failures_make_an_infra_error_string() -> None:
    infra_step = {"ok": False, "failures": [{"kind": "infra", "detail": "kafka down"}]}
    real_step = {"ok": False, "failures": [{"kind": "effect", "detail": "x not met"}]}
    assert is_infra(_first_error([infra_step]))
    assert _first_error([infra_step, real_step]) == "effect: x not met"
    assert not is_infra(_first_error([infra_step, real_step]))
    assert not is_infra(None)


def test_junit_marks_infra_as_error_not_failure() -> None:
    payload = {
        "scenarios": [
            {
                "scenario": "buy",
                "ok": False,
                "error": "infra: kafka down",
                "steps": [
                    {
                        "name": "s",
                        "ok": False,
                        "elapsed_ms": 1,
                        "failures": [{"kind": "infra", "detail": "kafka down"}],
                        "journey": [
                            {"label": "pay consumes t", "status": "timeout", "detail": "infra: x"}
                        ],
                    }
                ],
            }
        ]
    }
    xml = junit_xml(payload)
    assert "<error" in xml and "<failure" not in xml


def test_evidence_entity_comes_from_the_label_not_demo_names() -> None:
    assert _entity("kafka billing.invoiced consumed_by ledger not met") == "billing.invoiced"
    assert _entity("pg_main invoices INSERT") == "invoices"
    assert _entity("journey ledger-svc writes ora.ledger_entries INSERT") == "ledger_entries"
    assert _entity("journey ledger-svc consumes billing.invoiced") == "billing.invoiced"
    assert _entity("redis seat:1001 decr") == "seat:1001"
    assert _entity("nats acct.opened") == "acct.opened"


# --- watcher supervision ------------------------------------------------------------------


async def test_supervisor_restarts_a_failing_loop_and_records_the_gap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("qa_mcp.watchers.health.INITIAL_BACKOFF_S", 0.01)
    health = Health("kafka:x")
    stop = asyncio.Event()
    calls = {"n": 0, "resets": 0}

    async def body() -> None:
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("reset by peer")
        health.up()
        await stop.wait()

    async def reset() -> None:
        calls["resets"] += 1

    task = asyncio.create_task(supervise(health, body, stop, reset=reset))
    for _ in range(100):
        if health.state == "running" and calls["n"] >= 3:
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, 1)
    assert calls == {"n": 3, "resets": 2}
    assert health.restarts == 2 and len(health.gaps) == 1
    now = datetime.now(UTC)
    assert health.problem(now - timedelta(seconds=5), now) is not None
    assert health.problem(now + timedelta(seconds=1), now + timedelta(seconds=2)) is None


async def test_lossless_resume_is_not_a_gap() -> None:
    health = Health("cdc:x")
    health.down("blip")
    health.up(lost=False)
    now = datetime.now(UTC)
    assert health.problem(now - timedelta(minutes=1), now) is None
    assert health.snapshot()["restarts"] == 1


def test_thread_supervisor_restarts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("qa_mcp.watchers.health.INITIAL_BACKOFF_S", 0.01)
    health = Health("mysql:x")
    stop = threading.Event()
    calls = {"n": 0}

    def body() -> None:
        calls["n"] += 1
        if calls["n"] < 2:
            raise OSError("lost connection")
        health.up(lost=False)
        stop.wait(5)

    thread = threading.Thread(target=supervise_thread, args=(health, body, stop))
    thread.start()
    for _ in range(100):
        if calls["n"] >= 2:
            break
        time.sleep(0.01)
    stop.set()
    thread.join(2)
    assert not thread.is_alive() and health.restarts == 1 and health.state == "running"


def test_ring_reports_overflow_and_size_is_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    ring = Ring(maxlen=3)
    for n in range(5):
        ring.append(_event("t", n))
    assert ring.dropped == 2
    assert ring.lost_since(0) == 2
    assert ring.lost_since(2) == 0
    monkeypatch.setenv("QA_MCP_RING_SIZE", "123")
    assert ring_size() == 123 and Ring().maxlen == 123
    monkeypatch.setenv("QA_MCP_RING_SIZE", "nope")
    assert ring_size() == 20_000
    watcher: Any = type("W", (), {"ring": ring, "name": "w"})()
    now = datetime.now(UTC)
    assert "overflowed" in (coverage(watcher, 0, now, now) or "")


def test_hub_reports_watcher_health() -> None:
    hub = Hub()
    fake = KafkaFake()
    fake.health.down("x")
    hub.kafka["kafka_main"] = fake  # type: ignore[assignment]
    report = hub.health()
    assert report["kafka:kafka_main"]["state"] == "reconnecting"
    assert report["kafka:kafka_main"]["buffer_size"] == 5


async def test_kafka_probe_marks_an_unanswering_cluster_and_recovers_without_a_gap() -> None:
    from qa_mcp.watchers.kafka import KafkaWatcher

    class _Admin:
        def __init__(self) -> None:
            self.up = False

        async def describe_cluster(self) -> dict[str, object]:
            if not self.up:
                raise ConnectionError("no broker")
            return {}

    watcher = KafkaWatcher("kafka_main", "x:1")
    admin = _Admin()
    watcher._admin = admin  # type: ignore[assignment]
    await watcher._probe()
    assert watcher.health.state == "reconnecting"
    now = datetime.now(UTC)
    assert watcher.health.problem(now - timedelta(seconds=1), now)  # down now: infra
    admin.up = True
    await watcher._probe()
    assert watcher.health.state == "running"
    later = datetime.now(UTC) + timedelta(seconds=1)
    assert watcher.health.problem(now - timedelta(seconds=1), later) is None  # offsets: no gap
