"""Prometheus metrics for the server and the workers."""

import os

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    ProcessCollector,
    generate_latest,
    start_http_server,
)

REGISTRY = CollectorRegistry()
ProcessCollector(registry=REGISTRY)

QUEUE_DEPTH = Gauge("qa_queue_depth", "Jobs waiting in the Redis stream", registry=REGISTRY)
JOBS_INFLIGHT = Gauge("qa_jobs_inflight", "Scenarios running right now", registry=REGISTRY)
SCENARIO_DURATION = Histogram(
    "qa_scenario_duration_seconds",
    "Scenario runtime",
    registry=REGISTRY,
)
WATCHER_LAG = Gauge(
    "qa_watcher_lag_seconds", "Watcher lag", ["watcher"], registry=REGISTRY
)
WATCHER_BUFFER = Gauge(
    "qa_watcher_buffer_events", "Events held by a watcher", ["watcher"], registry=REGISTRY
)
TOOL_CALLS = Counter(
    "qa_tool_calls_total", "MCP tool calls", ["tool", "status"], registry=REGISTRY
)
SCHEMA_CACHE = Counter(
    "qa_schema_cache_total", "OpenAPI validator cache", ["result"], registry=REGISTRY
)


def render_metrics() -> bytes:
    return generate_latest(REGISTRY)


def serve_metrics(port: int | None = None) -> None:
    chosen = port if port is not None else int(os.environ.get("QA_MCP_METRICS_PORT", "0"))
    if chosen:
        start_http_server(chosen, registry=REGISTRY)
