"""Render a k6 script from a scenario. Secret values are never written into the file."""

import json
import re
from typing import Any

from qa_mcp.config.models import Scenario, Step
from qa_mcp.perf.models import LoadTest

_TEMPLATE = re.compile(r"\{\{\s*([A-Za-z_][\w]*)\s*\}\}")
_ONLY = re.compile(r"^\s*\{\{\s*([A-Za-z_][\w]*)\s*\}\}\s*$")
_SECRET = re.compile(
    r"\{\{\s*secret:([^}]+)\}\}|\{\{\s*secret\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}"
)


def service_env(service: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9]", "_", service).upper()
    return f"BASE_{cleaned}"


def render_script(scenario: Scenario, load: LoadTest) -> str:
    lines = [
        "import http from 'k6/http';",
        "import { check } from 'k6';",
        "",
        f"export const options = {json.dumps(_options(scenario, load), indent=2)};",
        "",
        "export default function () {",
        *_context_lines(scenario, load),
    ]
    for step in scenario.steps:
        lines.extend(_step_lines(step))
    lines.append("}")
    lines.append("")
    return "\n".join(lines)


def secret_env_names(scenario: Scenario) -> list[str]:
    found: list[str] = []
    for step in scenario.steps:
        for value in step.headers.values():
            for match in _SECRET.finditer(value):
                alias = (match.group(1) or match.group(2) or "").strip()
                name = _secret_env(alias)
                if name not in found:
                    found.append(name)
    return found


def _options(scenario: Scenario, load: LoadTest) -> dict[str, Any]:
    profile = load.profile
    scenario_options: dict[str, Any] = {"executor": profile.executor}
    if profile.executor == "ramping-vus":
        scenario_options["startVUs"] = 0
        scenario_options["stages"] = [
            {"duration": stage.duration, "target": stage.target} for stage in profile.stages
        ]
        scenario_options["gracefulRampDown"] = "5s"
    elif profile.executor == "constant-arrival-rate":
        scenario_options["rate"] = profile.rate or 1
        scenario_options["timeUnit"] = profile.time_unit
        scenario_options["duration"] = profile.duration or "30s"
        scenario_options["preAllocatedVUs"] = profile.pre_allocated_vus
        scenario_options["maxVUs"] = profile.max_vus
    else:
        scenario_options["vus"] = profile.vus or 1
        scenario_options["duration"] = profile.duration or "10s"
    thresholds = dict(load.thresholds)
    for step in scenario.steps:
        thresholds.setdefault(f"http_req_duration{{step:{step.name}}}", ["p(95)<60000"])
        thresholds.setdefault(f"http_reqs{{step:{step.name}}}", ["count>=0"])
        thresholds.setdefault(f"http_req_failed{{step:{step.name}}}", ["rate<1"])
    return {"scenarios": {load.load_test: scenario_options}, "thresholds": thresholds}


def _context_lines(scenario: Scenario, load: LoadTest) -> list[str]:
    lines: list[str] = []
    event_ids = load.data.event_ids
    if event_ids is not None and len(event_ids.range) == 2:
        start, end = event_ids.range
        lines.append("  const eventIds = [];")
        lines.append(f"  for (let n = {int(start)}; n <= {int(end)}; n += 1) eventIds.push(n);")
    lines.append("  const ctx = {")
    if event_ids is not None:
        lines.append("    event_id: eventIds[(__ITER + __VU - 1) % eventIds.length],")
    for name, value in scenario.vars.items():
        if name == "event_id" and event_ids is not None:
            continue
        lines.append(f"    {name}: {json.dumps(value)},")
    lines.append("  };")
    return lines


def _step_lines(step: Step) -> list[str]:
    method, path = _split(step.call)
    service = step.service or "default"
    url = _url_expr(service, path)
    headers = _headers_expr(step)
    tag = json.dumps(step.name)
    label = json.dumps(f"{step.name} status")
    status = _status_expr(step)
    body = _body_expr(step)
    call = method.lower()
    if call == "get":
        request = f"http.get({url}, {{ headers: {headers}, tags: {{ step: {tag} }} }})"
    else:
        request = (
            f"http.{call}({url}, {body}, {{ headers: {headers}, tags: {{ step: {tag} }} }})"
        )
    lines = [
        "  {",
        f"    const res = {request};",
        f"    check(res, {{ {label}: (r) => {status} }});",
    ]
    for name, expression in step.extract.items():
        selector = expression[2:] if expression.startswith("$.") else expression
        lines.append(f"    ctx.{name} = res.json({json.dumps(selector)});")
    lines.append("  }")
    return lines


def _split(call: str) -> tuple[str, str]:
    method, _, path = call.strip().partition(" ")
    return method.upper(), path


def _url_expr(service: str, path: str) -> str:
    converted = _interpolate(path)
    return "`${__ENV." + service_env(service) + "}" + converted + "`"


def _headers_expr(step: Step) -> str:
    fields = ["'Content-Type': 'application/json'"] if isinstance(step.body, (dict, list)) else []
    for key, value in step.headers.items():
        fields.append(f"{json.dumps(key)}: {_js_string(value)}")
    return "{ " + ", ".join(fields) + " }"


def _body_expr(step: Step) -> str:
    if step.body is None:
        return "null"
    return f"JSON.stringify({_js_value(step.body)})"


def _status_expr(step: Step) -> str:
    expected = step.expect.status
    if expected is None:
        return "r.status > 0"
    allowed = expected if isinstance(expected, list) else [expected]
    return " || ".join(f"r.status === {int(code)}" for code in allowed)


def _js_value(value: object) -> str:
    if isinstance(value, str):
        only = _ONLY.fullmatch(value)
        if only is not None:
            return f"ctx.{only.group(1)}"
        if "{{" in value:
            return _js_string(value)
        return json.dumps(value)
    if isinstance(value, dict):
        fields = ", ".join(
            f"{json.dumps(str(key))}: {_js_value(item)}" for key, item in value.items()
        )
        return "{ " + fields + " }"
    if isinstance(value, list):
        return "[" + ", ".join(_js_value(item) for item in value) + "]"
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    return json.dumps(value)


def _js_string(value: str) -> str:
    if "{{" not in value:
        return json.dumps(value)
    return "`" + _interpolate(value).replace("`", "") + "`"


def _interpolate(value: str) -> str:
    def secret(match: re.Match[str]) -> str:
        alias = (match.group(1) or match.group(2) or "").strip()
        return "${__ENV." + _secret_env(alias) + "}"

    replaced = _SECRET.sub(secret, value)

    def var(match: re.Match[str]) -> str:
        return "${ctx." + match.group(1) + "}"

    return _TEMPLATE.sub(var, replaced)


def _secret_env(alias: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9]", "_", alias).upper()
    return f"SECRET_{cleaned}"
