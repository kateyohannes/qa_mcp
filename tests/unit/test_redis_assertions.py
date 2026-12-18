"""#8: Redis key patterns, hash fields, values, TTL bounds, and choosing a connection."""

from datetime import UTC, datetime

import pytest

from qa_mcp.config.models import Expect, Step
from qa_mcp.runner.side_effects import Armed, _redis_state, evaluate
from qa_mcp.watchers.base import ChangeEvent
from qa_mcp.watchers.redis import _matches


def _ev(key: str, op: str = "hset", source: str = "cache") -> ChangeEvent:
    return ChangeEvent(
        source=source, kind="redis", entity=key, op=op, key=key, ts=datetime.now(UTC)
    )


class _FakeRedis:
    name = "cache"

    def __init__(self, state: dict[tuple[str, str | None], dict[str, object]]) -> None:
        self.state = state
        self.calls: list[tuple[str, str | None]] = []

    async def inspect(self, key: str, field: str | None = None) -> dict[str, object]:
        self.calls.append((key, field))
        return self.state[(key, field)]


def _step(**redis: object) -> Step:
    return Step(name="s", call="POST /x", expect=Expect.model_validate({"redis": [redis]}))


def test_glob_patterns() -> None:
    assert _matches("cart:42:items", "cart:*:items")
    assert _matches("cart:42", "cart:4?")
    assert not _matches("cart:42", "cart:4")
    assert _matches("cart:42", "cart:42")


async def test_hash_field_value_and_ttl() -> None:
    step = _step(key="cart:*", op="hset", field="qty", value="{{ qty }}", ttl_min=60, ttl_max=3600)
    fake = _FakeRedis({("cart:7", "qty"): {"type": "hash", "value": "2", "ttl": 1800}})
    armed = Armed(cursors=[], since=0, kafka=None, logs=[], redis={"cache": fake})
    events = await _redis_state(armed, step, [_ev("cart:7")], {"qty": 2}, str)
    report = evaluate(step, events, "", {"qty": 2}, str, {})[0]
    assert report.met, report
    assert report.expectation == "redis cart:* hset field qty = {{ qty }} ttl 60..3600"
    assert fake.calls == [("cart:7", "qty")]


@pytest.mark.parametrize(
    ("state", "ok"),
    [
        ({"type": "hash", "value": "3", "ttl": 1800}, False),  # wrong value
        ({"type": "hash", "value": "2", "ttl": -1}, False),  # no expiry
        ({"type": "hash", "value": "2", "ttl": 10}, False),  # below ttl_min
        ({"type": "hash", "value": None, "ttl": 1800}, False),  # field missing
    ],
)
async def test_state_mismatches_fail(state: dict[str, object], ok: bool) -> None:
    step = _step(key="cart:7", op="hset", field="qty", value=2, ttl_min=60)
    armed = Armed(
        cursors=[],
        since=0,
        kafka=None,
        logs=[],
        redis={"cache": _FakeRedis({("cart:7", "qty"): state})},
    )
    events = await _redis_state(armed, step, [_ev("cart:7")], {}, str)
    assert evaluate(step, events, "", {}, str, {})[0].met is ok


def test_connection_picks_the_instance() -> None:
    step = _step(key="session:*", op="set", connection="sessions")
    other = _ev("session:1", op="set", source="cache")
    assert evaluate(step, [other], "", {}, str, {})[0].met is False
    mine = _ev("session:1", op="set", source="sessions")
    report = evaluate(step, [other, mine], "", {}, str, {})[0]
    assert report.met and report.expectation == "redis sessions:session:* set"


def test_plain_expectation_label_is_unchanged() -> None:
    step = _step(key="event:42:available", op="decr")
    report = evaluate(step, [_ev("event:42:available", op="incrby")], "", {}, str, {})[0]
    assert report.met and report.expectation == "redis event:42:available decr"
