"""structlog configuration that scrubs secrets from every event."""

import sys
from collections.abc import Mapping, MutableMapping
from typing import Any, TextIO

import structlog

from qa_mcp.secrets.redact import REDACTOR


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


def configure_logging(stream: TextIO | None = None) -> None:
    structlog.configure(
        processors=[scrub_processor, structlog.processors.KeyValueRenderer()],
        logger_factory=structlog.PrintLoggerFactory(file=stream or sys.stderr),
        cache_logger_on_first_use=False,
    )


configure_logging()
