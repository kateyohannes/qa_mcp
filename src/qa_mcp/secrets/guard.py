"""Scrub every tool return value and exception message."""

import inspect
import json
import os
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

from qa_mcp.ops.metrics import TOOL_CALLS
from qa_mcp.paths import reports_root
from qa_mcp.secrets.redact import REDACTOR

Tool = Callable[..., Any]


def guarded(fn: Tool) -> Tool:
    if inspect.iscoroutinefunction(fn):

        async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
            try:
                value = await fn(*args, **kwargs)
            except Exception as exc:
                _audit(fn, args, kwargs, "error")
                return _failure(exc)
            _audit(fn, args, kwargs, "ok")
            return REDACTOR.scrub(value)

        async_wrapper.__signature__ = inspect.signature(fn)  # type: ignore[attr-defined]
        return _copy_meta(fn, async_wrapper)

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            value = fn(*args, **kwargs)
        except Exception as exc:
            _audit(fn, args, kwargs, "error")
            return _failure(exc)
        _audit(fn, args, kwargs, "ok")
        return REDACTOR.scrub(value)

    wrapper.__signature__ = inspect.signature(fn)  # type: ignore[attr-defined]
    return _copy_meta(fn, wrapper)


def _copy_meta(fn: Tool, wrapper: Tool) -> Tool:
    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    wrapper.__qualname__ = fn.__qualname__
    wrapper.__annotations__ = getattr(fn, "__annotations__", {})
    wrapper.__module__ = fn.__module__
    return wrapper


def _audit(fn: Tool, args: tuple[Any, ...], kwargs: dict[str, Any], status: str) -> None:
    TOOL_CALLS.labels(tool=fn.__name__, status=status).inc()
    safe = {
        key: value
        for key, value in kwargs.items()
        if key in {"env", "service", "run_id", "scenario_path", "name", "group_id"}
        and (isinstance(value, (str, int, float, bool)) or value is None)
    }
    record = {
        "ts": datetime.now(UTC).isoformat(),
        "tool": fn.__name__,
        "args": REDACTOR.scrub(safe),
        "caller": os.environ.get("QA_MCP_CALLER", "mcp"),
        "result_status": status,
    }
    path = Path(os.environ.get("QA_MCP_AUDIT", str(reports_root() / "audit.jsonl")))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")


def _failure(exc: Exception) -> dict[str, Any]:
    message = REDACTOR.scrub(str(exc))
    structlog.get_logger().error("tool_error", error=message)
    return {"ok": False, "error": message}
