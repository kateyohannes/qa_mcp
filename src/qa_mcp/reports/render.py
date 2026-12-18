"""JSON, JUnit XML, and HTML reports for a finished run."""

import json
from pathlib import Path
from typing import Any

from jinja2 import Environment
from junit_xml import TestCase, TestSuite, to_xml_report_string

_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>{{ suite }} {{ status }}</title>
<style>
body { font-family: ui-sans-serif, sans-serif; margin: 2rem; }
.fail { color: #9b1c1c; }
.pass { color: #166534; }
details { margin: 0.5rem 0; }
.hops { margin: 0.25rem 0 0.5rem 1rem; font-size: 0.9em; }
.skip { color: #6b7280; }
</style>
</head>
<body>
<h1>{{ suite }}
<span class="{{ 'pass' if status == 'passed' else 'fail' }}">{{ status }}</span>
</h1>
<p>{{ passed }} / {{ total }} passed in {{ elapsed }}s</p>
<p><a href="analysis.md">Analysis</a></p>
{% for scenario in scenarios %}
<details {% if not scenario.ok %}open{% endif %}>
<summary class="{{ 'pass' if scenario.ok else 'fail' }}">
{{ scenario.scenario }} — {{ 'pass' if scenario.ok else 'fail' }}
</summary>
<ul>
{% for step in scenario.steps %}
<li>{{ step.name }}: {{ 'ok' if step.ok else 'fail' }}
{% if step.trace_id %} (trace {{ step.trace_id }}){% endif %}
{% for failure in step.failures %}
<div>{{ failure.kind }}: {{ failure.detail }}</div>
{% endfor %}
{% if step.journey %}
<ol class="hops">
{% for hop in step.journey %}
{% set bad = hop.status in ['failed', 'timeout', 'still_running'] %}
{% set infra = bad and (hop.detail or '').startswith('infra:') %}
{% set css = 'pass' if hop.status == 'passed' else ('fail' if bad and not infra else 'skip') %}
<li class="{{ css }}">
{{ '✅' if hop.status == 'passed' else ('⚠️' if infra else ('❌' if bad else '⏭')) }}
{{ hop.label }} — {{ hop.status }}
{% if hop.hop_latency_ms is not none %}({{ hop.hop_latency_ms }}ms){% endif %}
{% if hop.detail %}: {{ hop.detail }}{% endif %}
</li>
{% endfor %}
</ol>
{% endif %}
</li>
{% endfor %}
</ul>
</details>
{% endfor %}
</body>
</html>
"""


def write_reports(
    directory: Path,
    run: dict[str, Any],
    scenarios: list[tuple[dict[str, Any], list[dict[str, Any]]]],
) -> dict[str, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    payload = build_payload(run, scenarios)
    json_path = directory / "report.json"
    junit_path = directory / "report.junit.xml"
    html_path = directory / "report.html"
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    junit_path.write_text(junit_xml(payload), encoding="utf-8")
    html_path.write_text(html_report(payload), encoding="utf-8")
    return {"json": json_path, "junit": junit_path, "html": html_path}


def junit_xml(payload: dict[str, Any]) -> str:
    suites: list[TestSuite] = []
    for scenario in payload["scenarios"]:
        cases: list[TestCase] = []
        for step in scenario["steps"]:
            case = TestCase(
                step["name"],
                classname=scenario["scenario"],
                elapsed_sec=float(step["elapsed_ms"]) / 1000,
                stdout=f"trace_id={step.get('trace_id') or ''}",
            )
            if not step["ok"]:
                failures = step.get("failures") or []
                message = (
                    "; ".join(f"{item.get('kind')}: {item.get('detail')}" for item in failures)
                    or scenario.get("error")
                    or "failed"
                )
                if failures and all(item.get("kind") == "infra" for item in failures):
                    # JUnit <error>: the check could not run (not a defect in the system).
                    case.add_error_info(message=message, output=message)
                else:
                    case.add_failure_info(message=message, output=message)
            cases.append(case)
            cases.extend(_hop_cases(scenario["scenario"], step))
        if not cases and not scenario["ok"]:
            case = TestCase(scenario["scenario"], classname=scenario["scenario"], elapsed_sec=0)
            error = scenario.get("error") or "failed"
            if str(error).startswith("infra:"):
                case.add_error_info(message=error)
            else:
                case.add_failure_info(message=error)
            cases.append(case)
        suites.append(TestSuite(scenario["scenario"], cases))
    return str(to_xml_report_string(suites))


def _hop_cases(scenario: str, step: dict[str, Any]) -> list[TestCase]:
    """One JUnit testcase per journey hop: `step › hop label`."""
    cases: list[TestCase] = []
    for hop in step.get("journey") or []:
        latency = hop.get("hop_latency_ms")
        case = TestCase(
            f"{step['name']} › {hop.get('label')}",
            classname=scenario,
            elapsed_sec=float(latency) / 1000 if isinstance(latency, (int, float)) else 0,
        )
        status = hop.get("status")
        detail = str(hop.get("detail") or status)
        if status in {"timeout", "still_running"} and detail.startswith("infra:"):
            case.add_error_info(message=f"{status}: {detail}", output=detail)
        elif status in {"failed", "timeout", "still_running"}:
            case.add_failure_info(message=f"{status}: {detail}", output=detail)
        elif status in {"skipped", "not_applicable", "pending"}:
            case.add_skipped_info(message=f"{status}: {detail}")
        cases.append(case)
    return cases


def html_report(payload: dict[str, Any]) -> str:
    ordered = sorted(payload["scenarios"], key=lambda item: (bool(item["ok"]), item["scenario"]))
    template = Environment(autoescape=True).from_string(_HTML)
    return str(
        template.render(
            suite=payload["suite"],
            status=payload["status"],
            passed=payload["passed"],
            total=payload["total"],
            elapsed=payload["elapsed_s"],
            scenarios=ordered,
        )
    )


def summary_markdown(payload: dict[str, Any]) -> str:
    lines = [
        f"# {payload['suite']} {payload['status']}",
        f"{payload['passed']} / {payload['total']} passed in {payload['elapsed_s']}s",
        "",
        "## Failures",
    ]
    failures = [item for item in payload["scenarios"] if not item["ok"]]
    if not failures:
        lines.append("None.")
    for scenario in failures:
        detail = scenario.get("error") or ""
        lines.append(f"- {scenario['scenario']}: {detail}")
    return "\n".join(lines) + "\n"


def build_payload(
    run: dict[str, Any],
    scenarios: list[tuple[dict[str, Any], list[dict[str, Any]]]],
) -> dict[str, Any]:
    started = run["started_at"]
    finished = run["finished_at"]
    elapsed = 0.0
    if started and finished:
        elapsed = (finished - started).total_seconds()
    items: list[dict[str, Any]] = []
    for scenario, steps in scenarios:
        items.append(
            {
                "scenario": scenario["scenario"],
                "ok": scenario["ok"],
                "duration_ms": scenario["duration_ms"],
                "error": scenario["error"],
                "steps": steps,
            }
        )
    passed = sum(1 for item in items if item["ok"])
    return {
        "run_id": run["id"],
        "suite": run["suite"],
        "env": run["env"],
        "status": run["status"],
        "passed": passed,
        "total": len(items),
        "elapsed_s": round(elapsed, 3),
        "scenarios": items,
    }
