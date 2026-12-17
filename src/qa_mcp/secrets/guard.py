"""Scrub every tool return value and exception message."""

import inspect
from collections.abc import Callable
from typing import Any

import structlog

from qa_mcp.secrets.redact import REDACTOR

Tool = Callable[..., Any]


def guarded(fn: Tool) -> Tool:
    if inspect.iscoroutinefunction(fn):

        async def async_wrapper(*args: Any, **kwargs: Any) -> Any:
            try:
                value = await fn(*args, **kwargs)
            except Exception as exc:
                return _failure(exc)
            return REDACTOR.scrub(value)

        async_wrapper.__signature__ = inspect.signature(fn)  # type: ignore[attr-defined]
        return _copy_meta(fn, async_wrapper)

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            value = fn(*args, **kwargs)
        except Exception as exc:
            return _failure(exc)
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


def _failure(exc: Exception) -> dict[str, Any]:
    message = REDACTOR.scrub(str(exc))
    structlog.get_logger().error("tool_error", error=message)
    return {"ok": False, "error": message}
