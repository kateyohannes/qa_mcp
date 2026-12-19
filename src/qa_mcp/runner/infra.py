"""Infrastructure problems versus failed expectations.

A missing event is only evidence of a defect when qa-mcp was actually watching. When a
watcher was disconnected, overflowed, could not be read, or could not be armed, an unmet
expectation is reported as `Failure(kind="infra")`: the system under test was not shown to
be wrong, the check could not be made. Runs whose only failures are `infra` end in status
`error`, never `failed`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from qa_mcp.watchers.base import Cursor, position_int
from qa_mcp.watchers.health import coverage

FAMILIES = {"kafka", "nats", "rabbit", "redis", "logs"}

# Errors that mean the scenario or environment config is wrong (a test bug), not that a
# dependency is unreachable.
_CONFIG_ERRORS: tuple[type[BaseException], ...] = (
    ValueError,
    KeyError,
    LookupError,
    TypeError,
    PermissionError,
    FileNotFoundError,
    NotImplementedError,
)


def kind_for(exc: BaseException) -> Literal["infra", "error"]:
    """`error` for config/test mistakes, `infra` for anything about reaching a dependency."""
    root = exc
    while isinstance(root, RuntimeError) and root.__cause__ is not None:
        root = root.__cause__
    return "error" if isinstance(root, _CONFIG_ERRORS) else "infra"


def family(watcher: object) -> str:
    """The first word of the expectation labels this watcher's events satisfy."""
    cls = type(watcher).__name__
    if cls.startswith("Kafka"):
        return "kafka"
    if cls.startswith("Nats"):
        return "nats"
    if cls.startswith("Rabbit"):
        return "rabbit"
    if cls.startswith("Redis"):
        return "redis"
    return str(getattr(watcher, "name", cls))


@dataclass
class Coverage:
    """Why some expectations could not be verified. Keys are a family (`kafka`), a DB source
    name (`pg_main`), or `<family> consumed_by <group>` for consumer-offset reads."""

    problems: dict[str, str] = field(default_factory=dict)

    def add(self, key: str, problem: str) -> None:
        self.problems.setdefault(key, problem)

    def __bool__(self) -> bool:
        return bool(self.problems)

    def for_label(self, label: str) -> str | None:
        words = label.split()
        if not words:
            return None
        head = words[0]
        if head == "journey":
            return None
        for key, problem in self.problems.items():
            if " consumed_by " in key:
                fam, _, group = key.partition(" consumed_by ")
                if head == fam and f"consumed_by {group}" in label:
                    return problem
        return self.problems.get(head)

    def for_hop(self, kind: str, broker: str, source: str | None, group: str | None) -> str | None:
        if kind == "db":
            return self.problems.get(source or "")
        if kind == "consume" and group:
            found = self.problems.get(f"{broker} consumed_by {group}")
            if found:
                return found
        return self.problems.get(broker)


def check(
    cursors: list[tuple[Any, Cursor]],
    errors: dict[str, str],
    start: datetime,
    end: datetime,
) -> Coverage:
    """Gaps, overflows and collect errors of the watchers a step armed."""
    found = Coverage()
    for key, problem in errors.items():
        found.add(key, problem)
    for watcher, cursor in cursors:
        gap = coverage(watcher, position_int(cursor.position, "seq"), start, end)
        if gap:
            found.add(family(watcher), gap)
    return found
