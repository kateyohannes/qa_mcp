"""Check planned hops in order. Each hop's clock starts when its parent passed.

Correlation is strict: an event that carries another trace never matches, and an event without
a trace matches only through the hop's `key` fields. There is no fallback to "any untraced row".
"""

from collections.abc import Callable
from typing import Any, Literal

from pydantic import BaseModel, Field

from qa_mcp.engine.suite import parse_duration
from qa_mcp.journey.expr import MISSING, Missing, resolve, same
from qa_mcp.journey.planner import Hop, Plan
from qa_mcp.runner.side_effects import entity_is
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.kafka import is_consumed

Status = Literal["pending", "passed", "failed", "timeout", "skipped", "not_applicable"]
TERMINAL = {"passed", "failed", "timeout", "skipped", "not_applicable"}


class HopResult(BaseModel):
    id: str
    parent: str | None = None
    kind: str
    service: str
    label: str
    status: Status = "pending"
    detail: str = ""
    latency_ms: float | None = None
    hop_latency_ms: float | None = None
    matched: list[str] = Field(default_factory=list)


class _Outcome(BaseModel):
    status: Literal["passed", "failed", "not_applicable", "wait"]
    detail: str = ""
    matched: list[str] = Field(default_factory=list)
    payload: dict[str, object] | None = None
    message: ChangeEvent | None = None


class JourneyEvaluator:
    def __init__(
        self,
        plan: Plan,
        *,
        trace_id: str,
        request: object,
        response: object,
        context: dict[str, Any],
        secret: Callable[[str], str],
        started: float,
        overrides: dict[str, str] | None = None,
    ) -> None:
        self.plan = plan
        self.trace_id = trace_id
        self.base_scopes: dict[str, object] = {"request": request, "response": response}
        self.context = context
        self.secret = secret
        self.started = started
        self.overrides = overrides or {}
        self.results = {
            hop.id: HopResult(
                id=hop.id, parent=hop.parent, kind=hop.kind, service=hop.service, label=hop.label
            )
            for hop in plan.hops
        }
        self.hops = {hop.id: hop for hop in plan.hops}
        self._payload: dict[str, dict[str, object] | None] = {}
        self._message: dict[str, ChangeEvent] = {}
        self._passed_at: dict[str, float] = {}

    def groups(self) -> set[str]:
        return {hop.consume.group for hop in self.plan.hops if hop.consume is not None}

    def done(self) -> bool:
        return all(result.status in TERMINAL for result in self.results.values())

    def skip_all(self, reason: str) -> None:
        for result in self.results.values():
            if result.status == "pending":
                result.status = "skipped"
                result.detail = reason

    def step(
        self,
        events: list[ChangeEvent],
        offsets: dict[str, dict[tuple[str, int], int]],
        now: float,
    ) -> bool:
        """Advance every hop that can move. Returns True when all hops are final."""
        for hop in self.plan.hops:
            result = self.results[hop.id]
            if result.status != "pending":
                continue
            start = self.started
            if hop.parent is not None:
                parent = self.results[hop.parent]
                if parent.status in {"failed", "timeout", "skipped"}:
                    result.status = "skipped"
                    result.detail = f"{parent.label} {parent.status}"
                    continue
                if parent.status == "not_applicable":
                    result.status = "not_applicable"
                    result.detail = f"{parent.label} did not apply"
                    continue
                if parent.status != "passed":
                    continue
                start = self._passed_at[hop.parent]
            outcome = self._try(hop, events, offsets)
            if outcome.status == "passed":
                result.status = "passed"
                result.matched = outcome.matched
                self._passed_at[hop.id] = now
                self._payload[hop.id] = outcome.payload
                if outcome.message is not None:
                    self._message[hop.id] = outcome.message
                result.latency_ms = round((now - self.started) * 1000, 1)
                result.hop_latency_ms = round((now - start) * 1000, 1)
            elif outcome.status in {"failed", "not_applicable"}:
                result.status = outcome.status
                result.detail = outcome.detail
                result.matched = outcome.matched
            elif now > start + parse_duration(self._within(hop)):
                if hop.consume is not None and hop.consume.optional:
                    result.status = "not_applicable"
                    result.detail = "optional branch did not happen"
                else:
                    result.status = "timeout"
                    result.detail = f"nothing within {self._within(hop)}: {outcome.detail}".rstrip(
                        ": "
                    )
        return self.done()

    def summary(self) -> list[HopResult]:
        return [self.results[hop.id] for hop in self.plan.hops]

    # -- internals -------------------------------------------------------------------------

    def _within(self, hop: Hop) -> str:
        if hop.label in self.overrides:
            return self.overrides[hop.label]
        spec = hop.write or hop.publish or hop.consume
        return spec.within if spec is not None else "10s"

    def _scopes(self, hop: Hop) -> dict[str, object]:
        scopes = dict(self.base_scopes)
        parent = hop.parent
        while parent is not None:
            ancestor = self.hops[parent]
            if ancestor.kind in {"consume", "publish"} and parent in self._payload:
                scopes["event"] = self._payload[parent]
                break
            parent = ancestor.parent
        return scopes

    def _try(
        self,
        hop: Hop,
        events: list[ChangeEvent],
        offsets: dict[str, dict[tuple[str, int], int]],
    ) -> _Outcome:
        if hop.kind == "consume":
            return self._consume(hop, offsets)
        scopes = self._scopes(hop)
        if hop.write is not None:
            spec_key, spec_check = hop.write.key, hop.write.check
            pool = [
                event
                for event in events
                if event.kind == "db"
                and event.source == hop.write.source
                and entity_is(event.entity, hop.write.table)
                and event.op == hop.write.op
            ]
            what = f"{hop.write.source}.{hop.write.table} {hop.write.op}"
            count = hop.write.count
        else:
            assert hop.publish is not None
            spec_key, spec_check = hop.publish.key, hop.publish.check
            pool = [
                event
                for event in events
                if event.kind == "kafka" and event.entity == hop.publish.topic
            ]
            what = f"message on {hop.publish.topic}"
            count = None
        wanted: dict[str, object] = {}
        for column, expression in spec_key.items():
            value = resolve(expression, scopes, self.context, self.secret)
            if isinstance(value, Missing):
                return _Outcome(status="failed", detail=f"key {column}: {expression} found nothing")
            wanted[column] = value
        mine = [event for event in pool if self._correlated(event, wanted)]
        if not mine:
            if pool:
                shown = ", ".join(f"{k}={v!r}" for k, v in wanted.items()) or "this trace"
                return _Outcome(status="wait", detail=f"{len(pool)} {what} seen, none with {shown}")
            return _Outcome(status="wait", detail=f"no {what} seen")
        if count is not None:
            if len(mine) < count:
                return _Outcome(status="wait", detail=f"{len(mine)} of {count} {what} so far")
            if len(mine) > count:
                return _Outcome(
                    status="failed",
                    detail=f"expected {count} {what}, got {len(mine)}",
                    matched=[_identity(e) for e in mine[:5]],
                )
        elif len(mine) > 1:
            return _Outcome(
                status="failed",
                detail=f"ambiguous: {len(mine)} {what} match the key",
                matched=[_identity(e) for e in mine[:5]],
            )
        chosen = mine[0]
        row = _row(chosen)
        for check_column, check_expr in spec_check.items():
            expected = resolve(check_expr, scopes, self.context, self.secret)
            if isinstance(expected, Missing):
                return _Outcome(
                    status="failed",
                    detail=f"check {check_column}: {check_expr} found nothing",
                    matched=[_identity(chosen)],
                )
            actual = row.get(check_column, MISSING)
            if not same(actual, expected):
                shown = "missing" if isinstance(actual, Missing) else repr(actual)
                return _Outcome(
                    status="failed",
                    detail=f"check {check_column}: {shown} ≠ {expected!r} ({check_expr})",
                    matched=[_identity(chosen)],
                )
        return _Outcome(
            status="passed",
            matched=[_identity(event) for event in mine[:5]],
            payload=row,
            message=chosen if hop.publish is not None else None,
        )

    def _consume(self, hop: Hop, offsets: dict[str, dict[tuple[str, int], int]]) -> _Outcome:
        assert hop.consume is not None and hop.parent is not None
        message = self._message.get(hop.parent)
        payload = self._payload.get(hop.parent)
        if message is None:
            return _Outcome(status="failed", detail="parent message was not recorded")
        scopes = dict(self.base_scopes)
        scopes["event"] = payload
        for field, expression in hop.consume.when.items():
            expected = resolve(expression, scopes, self.context, self.secret)
            if not same((payload or {}).get(field, MISSING), expected):
                return _Outcome(status="not_applicable", detail=f"when {field} did not match")
        raw = message.raw or {}
        partition, offset = raw.get("partition"), raw.get("offset")
        if not isinstance(partition, int) or not isinstance(offset, int):
            return _Outcome(status="failed", detail="message has no partition/offset")
        committed = offsets.get(hop.consume.group, {}).get((message.entity, partition))
        if is_consumed(committed, offset):
            return _Outcome(
                status="passed", matched=[_identity(message)], payload=payload, message=message
            )
        detail = (
            f"group {hop.consume.group} committed {committed} on partition {partition}, "
            f"message offset {offset}"
            if committed is not None
            else f"group {hop.consume.group} has no committed offset"
        )
        return _Outcome(status="wait", detail=detail)

    def _correlated(self, event: ChangeEvent, wanted: dict[str, object]) -> bool:
        if self.trace_id and event.trace_id and event.trace_id != self.trace_id:
            return False
        if not wanted:
            return bool(self.trace_id) and event.trace_id == self.trace_id
        row = _row(event)
        return all(same(row.get(column, MISSING), value) for column, value in wanted.items())


def _row(event: ChangeEvent) -> dict[str, object]:
    return dict(event.after or event.before or {})


def _identity(event: ChangeEvent) -> str:
    raw = event.raw or {}
    if "offset" in raw:
        topic = raw.get("topic") or event.entity
        return f"{topic}:{raw.get('partition')}:{raw.get('offset')}"
    if "id" in raw:
        return f"{event.source}:{raw['id']}"
    return f"{event.source}:{event.seq}"
