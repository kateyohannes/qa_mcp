"""#12: draft `routes` / `on_consume` service-map entries from what is already known: the
loaded OpenAPI (mutating routes), AsyncAPI roles, repo wiring snippets (producer/listener
calls), and the service's declared tables. Output is a JSON Patch for `propose_map_patch`,
so a person reviews and approves it as usual. Nothing is applied here."""

import re
from typing import Any

from qa_mcp.config.models import ServiceMap
from qa_mcp.spec.asyncapi import ROLES
from qa_mcp.spec.openapi import SPECS

_PRODUCE = [
    re.compile(r"""(?:send|publish|produce|emit|convertAndSend)\s*\(\s*["']([\w.\-:/]+)["']"""),
    re.compile(r"""new\s+ProducerRecord\s*<[^>]*>\s*\(\s*["']([\w.\-]+)["']"""),
]
_CONSUME = [
    re.compile(r"""@KafkaListener\s*\([^)]*topics\s*=\s*\{?\s*["']([\w.\-]+)["']"""),
    re.compile(r"""@RabbitListener\s*\([^)]*queues\s*=\s*\{?\s*["']([\w.\-]+)["']"""),
    re.compile(r"""(?:subscribe|consume)\s*\(\s*["']([\w.\-:/]+)["']"""),
    re.compile(r"""KafkaConsumer\s*\(\s*["']([\w.\-]+)["']"""),
]
_MUTATING = {"POST", "PUT", "PATCH", "DELETE"}


def topics_from_snippets(hits: list[dict[str, Any]]) -> tuple[dict[str, set[str]], set[str]]:
    """Producer topics (with the files they appear in) and consumer topics."""
    produced: dict[str, set[str]] = {}
    consumed: set[str] = set()
    for hit in hits:
        snippet = str(hit.get("snippet") or "")
        for pattern in _CONSUME:
            consumed.update(pattern.findall(snippet))
        for pattern in _PRODUCE:
            for topic in pattern.findall(snippet):
                if topic not in consumed:
                    produced.setdefault(topic, set()).add(str(hit.get("file") or ""))
    return produced, consumed


def _tokens(text: str) -> set[str]:
    words = {w for w in re.split(r"[^a-z0-9]+", text.lower()) if len(w) > 2}
    return words | {w.rstrip("s") for w in words}


def _pointer(*parts: str) -> str:
    return "/" + "/".join(p.replace("~", "~0").replace("/", "~1") for p in parts)


def propose_journeys(
    service_map: ServiceMap, service: str, hits: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    entry = service_map.services.get(service)
    if entry is None:
        raise KeyError(f"service {service!r} is not on the service map")
    produced, consumed = topics_from_snippets(hits or [])
    roles = ROLES.get(service, {})
    for topic in roles.get("publishes", []):
        produced.setdefault(topic, set())
    consumed.update(roles.get("consumes", []))
    for topic in entry.publishes:
        produced.setdefault(topic, set())
    consumed.update(entry.consumes)
    raw_tables = entry.db.get("tables")
    tables = [str(t) for t in raw_tables] if isinstance(raw_tables, list) else []
    source = str(entry.db.get("source") or "")
    spec = SPECS.get(service)
    notes: list[str] = []
    patch: list[dict[str, Any]] = []
    confidence: dict[str, str] = {}
    if spec is None:
        notes.append(
            f"no OpenAPI loaded for {service}: routes can't be proposed (call load_openapi)"
        )
    routes: dict[str, Any] = {}
    for endpoint in spec.endpoints if spec else []:
        if endpoint.method not in _MUTATING:
            continue
        route = f"{endpoint.method} {endpoint.path}"
        if route in entry.routes:
            continue
        route_tokens = _tokens(endpoint.path + " " + (endpoint.operation_id or ""))
        key = _response_key(endpoint.responses)
        publishes = [
            {"topic": topic, "key": {"id": key}} if key else {"topic": topic}
            for topic, files in sorted(produced.items())
            if route_tokens & (_tokens(topic) | {t for f in files for t in _tokens(f)})
        ]
        writes = [
            {
                "source": source,
                "table": str(t),
                "op": _op(endpoint.method),
                **({"key": {"id": key}} if key else {}),
            }
            for t in tables
            if source and route_tokens & _tokens(str(t))
        ]
        if not publishes and not writes:
            continue
        routes[route] = {"writes": writes, "publishes": publishes}
        confidence[route] = "medium" if key else "low (no id in the response schema: add a key)"
        patch.append(
            {
                "op": "add",
                "path": _pointer("services", service, "routes", route),
                "value": routes[route],
            }
        )
    on_consume: dict[str, Any] = {}
    for topic in sorted(consumed):
        if topic in entry.on_consume:
            continue
        on_consume[topic] = {"group": service, "writes": [], "publishes": []}
        confidence[f"on_consume {topic}"] = "low (fill writes/publishes and the real group name)"
        patch.append(
            {
                "op": "add",
                "path": _pointer("services", service, "on_consume", topic),
                "value": on_consume[topic],
            }
        )
    if not entry.routes and routes:
        patch = [
            {"op": "add", "path": _pointer("services", service, "routes"), "value": routes}
        ] + [p for p in patch if "/routes/" not in p["path"]]
    if not entry.on_consume and on_consume:
        patch = [p for p in patch if "/on_consume/" not in p["path"]] + [
            {"op": "add", "path": _pointer("services", service, "on_consume"), "value": on_consume}
        ]
    notes.append("Draft only: review keys/checks, then pass json_patch to propose_map_patch.")
    return {
        "service": service,
        "routes": routes,
        "on_consume": on_consume,
        "confidence": confidence,
        "json_patch": patch,
        "notes": notes,
    }


def _response_key(responses: dict[str, dict[str, Any]]) -> str | None:
    for status in ("201", "200", "202"):
        schema = responses.get(status)
        properties = schema.get("properties") if isinstance(schema, dict) else None
        if isinstance(properties, dict):
            for name in ("id", "uuid", "order_id", "orderId"):
                if name in properties:
                    return f"$.response.{name}"
    return None


def _op(method: str) -> str:
    return {"POST": "INSERT", "DELETE": "DELETE"}.get(method, "UPDATE")
