"""Read a configured correlation id from events, and build the request headers that carry it."""

from qa_mcp.config.models import CorrelationConfig
from qa_mcp.watchers.base import ChangeEvent

_MESSAGE_KINDS = {"kafka", "nats", "rabbit"}


def id_from(name: str, value: object) -> str | None:
    """`traceparent` values yield their trace id; any other header or field is used as is."""
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode(errors="replace")
    text = str(value).strip()
    if not text:
        return None
    if name.lower() == "traceparent":
        parts = text.split("-")
        return parts[1] if len(parts) >= 3 and parts[1] else None
    return text


def request_headers(config: CorrelationConfig, trace_id: str, traceparent: str) -> dict[str, str]:
    headers = {"traceparent": traceparent}
    if config.request_header and config.request_header.lower() != "traceparent":
        headers[config.request_header] = trace_id
    return headers


def apply(events: list[ChangeEvent], config: CorrelationConfig) -> list[ChangeEvent]:
    """Return events with `trace_id` filled from the configured headers, fields, or columns.
    Events that already carry a trace are left alone. Nothing is mutated in place."""
    out: list[ChangeEvent] = []
    for event in events:
        if event.trace_id:
            out.append(event)
            continue
        found = _find(event, config)
        out.append(event.model_copy(update={"trace_id": found}) if found else event)
    return out


def _find(event: ChangeEvent, config: CorrelationConfig) -> str | None:
    raw = event.raw or {}
    headers = raw.get("headers")
    if isinstance(headers, dict):
        lowered = {str(key).lower(): value for key, value in headers.items()}
        for name in config.message_headers:
            found = id_from(name, lowered.get(name.lower()))
            if found:
                return found
    row = event.after or event.before or {}
    names = config.message_fields if event.kind in _MESSAGE_KINDS else config.db_columns
    for name in names:
        found = id_from(name, row.get(name))
        if found:
            return found
    return None
