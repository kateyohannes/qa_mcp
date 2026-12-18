"""Watcher health and supervision.

Every watcher keeps a `Health`. A background loop that fails is restarted with backoff
instead of dying silently. While a watcher is disconnected it records a *gap*; a step whose
arm-to-collect window overlaps a gap (or a ring overflow) cannot trust an empty result, so
the runner reports an infrastructure error instead of a failed expectation.

Watchers that resume losslessly (Kafka/CDC offsets, Mongo resume tokens, Oracle ids, binlog
positions, logical slots) call `up(lost=False)`: the outage is logged but not a gap.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

log = logging.getLogger("qa_mcp.watchers")

INITIAL_BACKOFF_S = 0.5
MAX_BACKOFF_S = 30.0
_MAX_GAPS = 100


def _now() -> datetime:
    return datetime.now(UTC)


def probe_every_s() -> float:
    """How often a watcher checks its dependency answers (QA_MCP_WATCHER_PROBE_S, default 5).
    Client libraries retry silently (Kafka) or look idle on a hung socket (Redis, Mongo), so
    an outage is only seen by asking."""
    try:
        value = float(os.environ.get("QA_MCP_WATCHER_PROBE_S", "5"))
    except ValueError:
        return 5.0
    return value if value > 0 else 5.0


PROBE_TIMEOUT_S = 3.0


class Probe:
    def __init__(self) -> None:
        self.every = probe_every_s()
        self._last = time.monotonic()

    def due(self) -> bool:
        now = time.monotonic()
        if now - self._last >= self.every:
            self._last = now
            return True
        return False


class Health:
    def __init__(self, name: str) -> None:
        self.name = name
        self.state = "running"
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None
        self.restarts = 0
        self.down_since: datetime | None = None
        self.gaps: deque[tuple[datetime, datetime]] = deque(maxlen=_MAX_GAPS)
        self._lock = threading.Lock()

    def down(self, exc: BaseException | str) -> None:
        text = exc if isinstance(exc, str) else f"{type(exc).__name__}: {exc}"
        with self._lock:
            first = self.down_since is None
            if first:
                self.down_since = _now()
            self.state = "reconnecting"
            self.last_error = text[:300]
            self.last_error_at = _now()
            self.restarts += 1
        if first:
            log.warning("watcher %s disconnected: %s", self.name, text[:300])

    def up(self, *, lost: bool = True) -> None:
        with self._lock:
            since = self.down_since
            self.down_since = None
            self.state = "running"
            if since is not None and lost:
                self.gaps.append((since, _now()))
        if since is not None:
            log.info("watcher %s reconnected (%s)", self.name, "gap" if lost else "resumed")

    def note(self, exc: BaseException | str) -> None:
        """A transient error that did not stop the watcher (kept for `health`)."""
        text = exc if isinstance(exc, str) else f"{type(exc).__name__}: {exc}"
        with self._lock:
            self.last_error = text[:300]
            self.last_error_at = _now()
        log.debug("watcher %s: %s", self.name, text[:300])

    def problem(self, start: datetime, end: datetime) -> str | None:
        """Why events between `start` and `end` may be missing, or None."""
        with self._lock:
            if self.down_since is not None and self.down_since <= end:
                return (
                    f"watcher {self.name} disconnected since {self.down_since.isoformat()}"
                    f" ({self.last_error})"
                )
            for gap_start, gap_end in self.gaps:
                if gap_start <= end and gap_end >= start:
                    return (
                        f"watcher {self.name} was disconnected from {gap_start.isoformat()}"
                        f" to {gap_end.isoformat()}; events in that span may be missing"
                    )
        return None

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "state": self.state,
                "last_error": self.last_error,
                "last_error_at": self.last_error_at.isoformat() if self.last_error_at else None,
                "restarts": self.restarts,
                "down_since": self.down_since.isoformat() if self.down_since else None,
                "gaps": len(self.gaps),
            }


async def supervise(
    health: Health,
    body: Callable[[], Awaitable[None]],
    stop: asyncio.Event,
    *,
    reset: Callable[[], Awaitable[None]] | None = None,
) -> None:
    """Run `body` until `stop` is set. `body` (re)connects, calls `health.up()` when ready,
    and loops; when it raises, `reset` tears down what it built and it is run again with
    exponential backoff. A body that returns before stop counts as a failure."""
    delay = INITIAL_BACKOFF_S
    while not stop.is_set():
        try:
            await body()
            if stop.is_set():
                return
            raise RuntimeError("watch loop ended")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if health.state == "running":
                delay = INITIAL_BACKOFF_S
            health.down(exc)
        if reset is not None:
            try:
                await reset()
            except Exception as exc:  # teardown of a broken client
                health.note(exc)
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
            return
        except TimeoutError:
            pass
        delay = min(MAX_BACKOFF_S, delay * 2)


def supervise_thread(
    health: Health,
    body: Callable[[], None],
    stop: threading.Event,
) -> None:
    """Thread version of `supervise` (binlog and logical replication readers)."""
    delay = INITIAL_BACKOFF_S
    while not stop.is_set():
        try:
            body()
            if stop.is_set():
                return
            raise RuntimeError("watch loop ended")
        except Exception as exc:
            if health.state == "running":
                delay = INITIAL_BACKOFF_S
            health.down(exc)
        if stop.wait(delay):
            return
        delay = min(MAX_BACKOFF_S, delay * 2)


def coverage(watcher: object, cursor_seq: int, start: datetime, end: datetime) -> str | None:
    """Combined gap + overflow check for any watcher that has `health` and/or `ring`."""
    health = getattr(watcher, "health", None)
    if isinstance(health, Health):
        found = health.problem(start, end)
        if found:
            return found
    ring = getattr(watcher, "ring", None)
    lost = getattr(ring, "lost_since", None)
    if callable(lost):
        dropped = lost(cursor_seq)
        if dropped:
            name = getattr(watcher, "name", "watcher")
            return (
                f"watcher {name} event buffer overflowed: {dropped} events were dropped before"
                " collect (raise QA_MCP_RING_SIZE or narrow the window)"
            )
    return None
