"""YAML validation for scenarios and service maps."""

from typing import Any

import yaml
from pydantic import ValidationError

from qa_mcp.config.models import Scenario, ServiceMap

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

    known = set(service_map.services)
    errors: list[dict[str, str]] = []
    for service, entry in service_map.services.items():
        for dep in entry.depends_on:
            if dep not in known:
                errors.append(
                    {
                        "path": f"services.{service}.depends_on",
                        "msg": f"unknown service {dep!r}",
                    }
                )
    for index, flow in enumerate(service_map.flows):
        for name in _flow_service_names(flow, known):
            errors.append(
                {
                    "path": f"flows.{index}",
                    "msg": f"unknown service {name!r}",
                }
            )
    if errors:
        return {"ok": False, "errors": errors}
    return {"ok": True}
