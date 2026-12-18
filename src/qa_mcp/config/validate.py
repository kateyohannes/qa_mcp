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
    published = set(service_map.external_topics)
    for entry in service_map.services.values():
        published.update(entry.publishes)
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
        result["warnings"] = [
            "oracle_poll is a dev fallback only; use a cdc connection for Debezium"
        ]
    return result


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
