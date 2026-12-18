"""Per-environment HTTP timeouts and side-effect wait scaling."""

import pytest

from qa_mcp.config.models import Environment, Step
from qa_mcp.runner.side_effects import collect_window
from qa_mcp.runner.step import client
from qa_mcp.runner.waits import WITHIN_SCALE, scaled, wait_s


def _env(**extra: object) -> Environment:
    return Environment.model_validate({"name": "e", "base_urls": {}, "connections": {}, **extra})


async def test_http_timeouts_come_from_the_environment() -> None:
    async with client(_env(http_timeout_s=90, http_connect_timeout_s=12)) as http:
        assert http.timeout.read == 90
        assert http.timeout.connect == 12
    async with client() as http:
        assert http.timeout.read == 30


def test_within_scale_multiplies_every_wait() -> None:
    step = Step.model_validate(
        {"name": "s", "call": "GET /x", "expect": {"kafka": [{"topic": "t", "within": "5s"}]}}
    )
    assert collect_window(step, _env()) == 5
    token = WITHIN_SCALE.set(2.5)
    try:
        assert wait_s("4s") == 10
        assert scaled(2.0) == 5
        assert collect_window(step, _env()) == 12.5
    finally:
        WITHIN_SCALE.reset(token)


@pytest.mark.parametrize("bad", [{"within_scale": 0}, {"http_timeout_s": -1}])
def test_bad_values_are_refused(bad: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        _env(**bad)
