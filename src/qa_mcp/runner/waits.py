"""Side-effect waits, scaled for the running environment (Environment.within_scale).

execute_scenario sets the scale for its task, so concurrent scenarios on different
environments don't share it. Every `within` (and the built-in defaults) goes through wait_s().
"""

from contextvars import ContextVar

from qa_mcp.engine.suite import parse_duration

WITHIN_SCALE: ContextVar[float] = ContextVar("qa_mcp_within_scale", default=1.0)


def wait_s(text: str) -> float:
    """Seconds for a `within` such as "5s", times the environment's within_scale."""
    return parse_duration(text) * WITHIN_SCALE.get()


def scaled(seconds: float) -> float:
    """A built-in default wait (seconds), times the environment's within_scale."""
    return seconds * WITHIN_SCALE.get()
