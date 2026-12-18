"""YAML validation for scenarios and service maps."""

import re
from typing import Any

import yaml
from pydantic import ValidationError

from qa_mcp.config.models import Scenario, ServiceMap

_SECRET_REF = re.compile(r"^(env|file|vault):")

ValidationResult = dict[str, Any]


def _errors(exc: ValidationError) -> list[dict[str, str]]:
    return [
        {"path": ".".join(str(part) for part in err["loc"]), "msg": err["msg"]}
        for err in exc.errors()
    ]


def _load_mapping(yaml_text: str) -> tuple[dict[str, Any] | None, ValidationResult | None]:
    try:
        loaded = yaml.safe_load(yaml_text)
    except yaml.YAMLError as exc:
        return None, {"ok": False, "errors": [{"path": "", "msg": str(exc)}]}
    if not isinstance(loaded, dict):
        return None, {
            "ok": False,
            "errors": [{"path": "", "msg": "document must be a mapping"}],
        }
    return loaded, None


def validate_scenario_text(yaml_text: str) -> ValidationResult:
    """Validate scenario YAML. Returns ok, or errors with field paths."""
    loaded, failed = _load_mapping(yaml_text)
    if failed is not None or loaded is None:
        return failed or {"ok": False, "errors": [{"path": "", "msg": "empty document"}]}
    try:
        Scenario.model_validate(loaded)
    except ValidationError as exc:
        return {"ok": False, "errors": _errors(exc)}
    return {"ok": True}


def _flow_service_names(flow: str, known: set[str]) -> list[str]:
    """Return flow tokens that are meant to be service names.

    Topics in the documented flow format contain a dot (`order.created`).
    Tokens without a dot are service names and must exist on the map.
    """
    missing: list[str] = []
    for raw in flow.replace("->", "→").split("→"):
        name = raw.strip()
        if not name or "." in name or name in known:
            continue
        missing.append(name)
    return missing


def validate_service_map_text(yaml_text: str) -> ValidationResult:
    """Validate a service map, including depends_on and flow service names."""
    loaded, failed = _load_mapping(yaml_text)
    if failed is not None or loaded is None:
        return failed or {"ok": False, "errors": [{"path": "", "msg": "empty document"}]}
    try:
        service_map = ServiceMap.model_validate(loaded)
    except ValidationError as exc:
        return {"ok": False, "errors": _errors(exc)}

    known = set(service_map.services) | set(service_map.libraries)
    errors: list[dict[str, str]] = []
    warnings: list[str] = []
    published = set(service_map.external_topics)
    for entry in service_map.services.values():
        published.update(entry.publishes)
        for route_spec in entry.routes.values():
            published.update(item.topic for item in route_spec.publishes)
        for consume_spec in entry.on_consume.values():
            published.update(item.topic for item in consume_spec.publishes)
    errors.extend(_journey_errors(service_map, published, warnings))
    for service, entry in service_map.services.items():
        for dep in entry.depends_on:
            if dep not in known:
                errors.append(
                    {
                        "path": f"services.{service}.depends_on",
                        "msg": f"unknown service {dep!r}",
                    }
                )
        for topic in entry.consumes:
            if topic not in published:
                errors.append(
                    {
                        "path": f"services.{service}.consumes",
                        "msg": f"topic {topic!r} is not published or marked external",
                    }
                )
        for alias, ref in entry.secrets.items():
            if _SECRET_REF.match(ref) is None:
                errors.append(
                    {
                        "path": f"services.{service}.secrets.{alias}",
                        "msg": "secret values must be env:, file:, or vault: references",
                    }
                )
    errors.extend(_overlap_errors(service_map))
    for index, flow in enumerate(service_map.flows):
        for name in _flow_service_names(flow, set(service_map.services)):
            errors.append(
                {
                    "path": f"flows.{index}",
                    "msg": f"unknown service {name!r}",
                }
            )
    if errors:
        return {"ok": False, "errors": errors}
    result: ValidationResult = {"ok": True}
    if "oracle_poll" in yaml_text or re.search(r"kind:\s*oracle\b", yaml_text):
        warnings.append("oracle_poll is a dev fallback only; use a cdc connection for Debezium")
    if warnings:
        result["warnings"] = warnings
    return result


_ROUTE = re.compile(r"^(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS) /\S*$")


def _journey_errors(
    service_map: ServiceMap, published: set[str], warnings: list[str]
) -> list[dict[str, str]]:
    """Phase 9 checks: route keys, consumed topics are published, expressions parse."""
    from qa_mcp.journey.expr import valid

    errors: list[dict[str, str]] = []
    consumed: set[str] = set()

    def expressions(path: str, values: dict[str, object]) -> None:
        for field, expression in values.items():
            problem = valid(expression)
            if problem:
                errors.append({"path": f"{path}.{field}", "msg": problem})

    def outputs(path: str, writes: list[Any], publishes: list[Any]) -> None:
        for index, write in enumerate(writes):
            expressions(f"{path}.writes.{index}.key", dict(write.key))
            expressions(f"{path}.writes.{index}.check", write.check)
        for index, publish in enumerate(publishes):
            expressions(f"{path}.publishes.{index}.key", dict(publish.key))
            expressions(f"{path}.publishes.{index}.check", publish.check)
            if not publish.key:
                warnings.append(
                    f"{path}.publishes.{index}: no key; the hop matches by trace id only"
                )

    for service, entry in service_map.services.items():
        for route, spec in entry.routes.items():
            path = f"services.{service}.routes.{route}"
            if not _ROUTE.match(route):
                errors.append({"path": path, "msg": "route must look like 'POST /orders'"})
            outputs(path, spec.writes, spec.publishes)
        for topic, consume in entry.on_consume.items():
            path = f"services.{service}.on_consume.{topic}"
            consumed.add(topic)
            if topic not in published:
                errors.append(
                    {"path": path, "msg": f"topic {topic!r} is not published or marked external"}
                )
            expressions(f"{path}.when", consume.when)
            outputs(path, consume.writes, consume.publishes)
    journey_topics: set[str] = set()
    for entry in service_map.services.values():
        for route_spec in entry.routes.values():
            journey_topics.update(item.topic for item in route_spec.publishes)
        for consume_spec in entry.on_consume.values():
            journey_topics.update(item.topic for item in consume_spec.publishes)
    for service, entry in service_map.services.items():
        for topic in entry.consumes:
            if topic in journey_topics and topic not in entry.on_consume:
                warnings.append(
                    f"{service} consumes {topic!r} but has no on_consume entry; "
                    "journeys stop at that topic"
                )
    return errors


def _overlap_errors(service_map: ServiceMap) -> list[dict[str, str]]:
    named = [(name, entry.paths) for name, entry in service_map.services.items()]
    errors: list[dict[str, str]] = []
    for index, (left, paths) in enumerate(named):
        for right, other in named[index + 1 :]:
            for path in paths:
                for candidate in other:
                    if _paths_overlap(path, candidate):
                        errors.append(
                            {
                                "path": f"services.{left}.paths",
                                "msg": f"path {path!r} overlaps {right} path {candidate!r}",
                            }
                        )
    return errors


def _paths_overlap(left: str, right: str) -> bool:
    if left == right:
        return True
    a = _path_stem(left)
    b = _path_stem(right)
    if not a or not b:
        return False
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


def _path_stem(path: str) -> str:
    text = path.replace("\\", "/").rstrip("/")
    for suffix in ("/**", "/*"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
    return text.rstrip("/")
