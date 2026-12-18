"""Logging: structlog plus the standard library, both scrubbed of secrets, to stderr.

stdout is the MCP stdio channel, so nothing is ever logged there.

Environment:
- `QA_MCP_LOG_LEVEL`  debug|info|warning|error (default info)
- `QA_MCP_LOG_FORMAT` kv (default, `key=value` lines) | json (one JSON object per line)

`bind(run_id=..., scenario=...)` adds context to every log line in the current task.
"""

import logging
import os
import sys
from collections.abc import Iterator, Mapping, MutableMapping
from contextlib import contextmanager
from typing import Any, TextIO

import structlog

from qa_mcp.secrets.redact import REDACTOR

# Libraries that log a line per reconnect attempt or fetch; qa-mcp reports their state itself.
_NOISY = (
    "aiokafka",
    "kafka",
    "pymongo",
    "motor",
    "nats",
    "aio_pika",
    "aiormq",
    "asyncio",
    "httpx",
    "httpcore",
    "urllib3",
    "docker",
    "pymysqlreplication",
    "sqlalchemy",
)


def scrub_processor(
    _logger: Any, _method: str, event_dict: MutableMapping[str, Any]
) -> Mapping[str, Any]:
    exc_info = event_dict.pop("exc_info", None)
    if exc_info:
        event_dict["exception"] = REDACTOR.scrub(str(exc_info))
    scrubbed = REDACTOR.scrub(event_dict)
    if isinstance(scrubbed, dict):
        return scrubbed
    return {"event": scrubbed}


def log_level() -> int:
    name = os.environ.get("QA_MCP_LOG_LEVEL", "info").upper()
    level = logging.getLevelName(name)
    return level if isinstance(level, int) else logging.INFO


def _renderer() -> Any:
    if os.environ.get("QA_MCP_LOG_FORMAT", "kv").lower() == "json":
        return structlog.processors.JSONRenderer(default=str)
    return structlog.processors.KeyValueRenderer()


def configure_logging(stream: TextIO | None = None) -> None:
    target = stream or sys.stderr
    level = log_level()
    shared: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    structlog.configure(
        processors=[*shared, scrub_processor, _renderer()],
        logger_factory=structlog.PrintLoggerFactory(file=target),
        wrapper_class=structlog.make_filtering_bound_logger(level),
        cache_logger_on_first_use=False,
    )
    # Standard-library loggers (qa_mcp.* and libraries) go through the same scrub + renderer.
    handler = logging.StreamHandler(target)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            foreign_pre_chain=[*shared, structlog.stdlib.add_logger_name],
            processors=[
                structlog.stdlib.ProcessorFormatter.remove_processors_meta,
                scrub_processor,
                _renderer(),
            ],
        )
    )
    handler.set_name("qa_mcp")
    root = logging.getLogger()
    for existing in list(root.handlers):
        if existing.get_name() == "qa_mcp":
            root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)
    for name in _NOISY:
        logging.getLogger(name).setLevel(max(level, logging.WARNING))


@contextmanager
def bind(**values: object) -> Iterator[None]:
    """Context (run_id, scenario, step, worker) on every log line inside the block."""
    tokens = structlog.contextvars.bind_contextvars(**values)
    try:
        yield
    finally:
        structlog.contextvars.reset_contextvars(**tokens)


configure_logging()
