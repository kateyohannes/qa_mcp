"""#5: correlation ids from a configured request header, message header, payload field or
column; matches without a trace are reported as `untraced`."""

from datetime import UTC, datetime

from qa_mcp.config.models import CorrelationConfig, Expect, Step
from qa_mcp.correlation import apply, id_from, request_headers
from qa_mcp.runner.side_effects import evaluate
from qa_mcp.watchers.base import ChangeEvent

TRACE = "f" * 32


def _event(**fields: object) -> ChangeEvent:
    base: dict[str, object] = {"source": "s", "kind": "db", "entity": "orders", "op": "INSERT"}
    base.update(fields)
    base.setdefault("ts", datetime.now(UTC))
    return ChangeEvent.model_validate(base)


def test_request_carries_traceparent_and_the_configured_header() -> None:
    tp = f"00-{TRACE}-{'1' * 16}-01"
    assert request_headers(CorrelationConfig(), TRACE, tp) == {"traceparent": tp}
    custom = CorrelationConfig(request_header="X-Correlation-Id")
    assert request_headers(custom, TRACE, tp) == {"traceparent": tp, "X-Correlation-Id": TRACE}


def test_ids_from_headers_fields_and_columns() -> None:
    assert id_from("traceparent", f"00-{TRACE}-x-01") == TRACE
    assert id_from("X-Correlation-Id", b"abc") == "abc"
    config = CorrelationConfig(
        message_headers=["x-correlation-id"], message_fields=["correlationId"], db_columns=["corr"]
    )
    by_header = _event(kind="kafka", raw={"headers": {"X-Correlation-Id": "h1"}})
    by_field = _event(kind="nats", after={"correlationId": "f1"})
    by_column = _event(after={"corr": "c1"})
    already = _event(after={"corr": "other"}, trace_id="t0")
    out = apply([by_header, by_field, by_column, already], config)
    assert [e.trace_id for e in out] == ["h1", "f1", "c1", "t0"]
    assert by_header.trace_id is None


def test_matches_are_tagged_trace_or_untraced() -> None:
    step = Step(
        name="s",
        call="POST /x",
        expect=Expect.model_validate(
            {"db": [{"source": "s", "table": "orders", "op": "INSERT", "match": {"id": 1}}]}
        ),
    )
    traced = _event(after={"id": 1}, trace_id=TRACE)
    untraced = _event(after={"id": 1})
    assert evaluate(step, [traced], TRACE, {}, str, {})[0].correlation == "trace"
    report = evaluate(step, [untraced], TRACE, {}, str, {})[0]
    assert report.met is True and report.correlation == "untraced"
    assert evaluate(step, [untraced], TRACE, {}, str, {}, strict=True)[0].met is False
