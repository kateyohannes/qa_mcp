"""Bounded evidence for a failed step, plus the files the analysis tools read."""

import json
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from qa_mcp.analysis.grouping import group_failures, normalize
from qa_mcp.config.models import ServiceMap
from qa_mcp.infra.docker import docker_health, docker_logs
from qa_mcp.paths import evidence_file, group_index_file, reports_root, run_dir

LOG_LIMIT = 50
BODY_LIMIT = 4096
SUMMARY_LIMIT = 2048
EVIDENCE_LIMIT = 8192
GROUP_LIMIT = 50
JAEGER = os.environ.get("QA_MCP_JAEGER", "http://127.0.0.1:16686")


def cap_logs(
    logs: dict[str, list[str]], limit: int = LOG_LIMIT
) -> tuple[dict[str, list[str]], bool]:
    truncated = False
    capped: dict[str, list[str]] = {}
    for container, lines in logs.items():
        ranked = sorted(lines, key=_rank)
        if len(ranked) > limit:
            truncated = True
        capped[container] = [line[:500] for line in ranked[:limit]]
    return capped, truncated


def step_record(
    scenario: str,
    step: dict[str, Any],
    evidence_id: str,
) -> dict[str, Any]:
    failures = _dicts(step.get("failures"))
    unmet = [
        str(item.get("expectation") or "")
        for item in _dicts(step.get("effects"))
        if not item.get("met") and item.get("expectation")
    ]
    first = failures[0] if failures else {}
    kind = str(first.get("kind") or "error")
    message = "; ".join(unmet) if unmet else str(first.get("detail") or "failed")
    return {
        "scenario": scenario,
        "step": str(step.get("name") or ""),
        "kind": kind,
        "entity": _entity(message),
        "message": normalize(message),
        "evidence_id": evidence_id,
    }


def build_evidence(
    scenario: str,
    step: dict[str, Any],
    *,
    logs: dict[str, list[str]],
    infra: dict[str, dict[str, object]],
    trace: dict[str, object] | None,
    flows: list[str],
) -> dict[str, Any]:
    failures = _dicts(step.get("failures"))
    expectations = []
    for item in _dicts(step.get("effects")):
        expectations.append(
            {
                "expectation": item.get("expectation"),
                "met": bool(item.get("met")),
                "near_misses": _strings(item.get("near_misses"))[:5],
            }
        )
    capped, truncated = cap_logs(logs)
    request = step.get("request") if isinstance(step.get("request"), dict) else {}
    excerpt = str(step.get("response_excerpt") or "")
    detail = " ".join(str(item.get("detail") or "") for item in failures)
    payload: dict[str, Any] = {
        "scenario": scenario,
        "step": step.get("name"),
        "trace_id": step.get("trace_id") or "",
        "request": request,
        "response": {"status": step.get("status"), "body": excerpt[:BODY_LIMIT]},
        "failures": failures,
        "expectations": expectations,
        "logs": capped,
        "infra": infra,
        "trace": trace,
        "related_flow": _related(
            detail + " " + " ".join(str(item.get("expectation") or "") for item in expectations),
            flows,
        ),
        "truncated": truncated or len(excerpt) > BODY_LIMIT,
    }
    return payload


async def publish_run(
    directory: Path,
    run: dict[str, Any],
    pairs: list[tuple[dict[str, Any], list[dict[str, Any]]]],
) -> None:
    env = run.get("env")
    service_map = _load_map(env if isinstance(env, str) else None)
    flows = list(service_map.flows)
    containers = [entry.container for entry in service_map.services.values() if entry.container]
    started = run.get("started_at")
    since = max(0.0, started.timestamp() - 30) if isinstance(started, datetime) else 0
    logs = await _logs(containers, since)
    infra = await _infra(containers)
    evidence_dir = directory / "evidence"
    evidence_dir.mkdir(parents=True, exist_ok=True)
    records: list[dict[str, Any]] = []
    for scenario, steps in pairs:
        for index, step in enumerate(steps):
            if step.get("ok"):
                continue
            evidence_id = str(step.get("id") or f"{scenario.get('id')}:{index}")
            trace_id = str(step.get("trace_id") or "")
            trace = await fetch_trace(trace_id) if trace_id else None
            payload = build_evidence(
                str(scenario.get("scenario") or ""),
                step,
                logs=logs,
                infra=infra,
                trace=trace,
                flows=flows,
            )
            (evidence_dir / f"{_safe(evidence_id)}.json").write_text(
                json.dumps(payload),
                encoding="utf-8",
            )
            records.append(step_record(str(scenario.get("scenario") or ""), step, evidence_id))
    groups = group_failures(records)
    (directory / "groups.json").write_text(json.dumps(groups), encoding="utf-8")
    group_index = reports_root() / "group-index"
    group_index.mkdir(parents=True, exist_ok=True)
    run_id = str(run.get("id") or directory.name)
    for group in groups:
        group_id = str(group["group_id"])
        group_index_file(group_id).parent.mkdir(parents=True, exist_ok=True)
        group_index_file(group_id).write_text(
            json.dumps({"run_id": run_id, "group": group}),
            encoding="utf-8",
        )


def run_summary(payload: dict[str, Any], groups: list[dict[str, Any]]) -> dict[str, Any]:
    total = int(payload.get("total") or 0)
    passed = int(payload.get("passed") or 0)
    slowest: list[dict[str, object]] = []
    for scenario in payload.get("scenarios") or []:
        if not isinstance(scenario, dict):
            continue
        for step in scenario.get("steps") or []:
            if not isinstance(step, dict):
                continue
            slowest.append(
                {
                    "scenario": scenario.get("scenario"),
                    "step": step.get("name"),
                    "elapsed_ms": step.get("elapsed_ms"),
                }
            )
    slowest.sort(key=lambda item: _elapsed(item.get("elapsed_ms")), reverse=True)
    summary = {
        "run_id": payload.get("run_id"),
        "status": payload.get("status"),
        "passed": passed,
        "failed": total - passed,
        "total": total,
        "duration_s": payload.get("elapsed_s"),
        "pass_rate": round(passed / total, 3) if total else 0,
        "groups": [
            {
                "group_id": group.get("group_id"),
                "title": group.get("title"),
                "count": group.get("count"),
            }
            for group in groups[:10]
        ],
        "slowest": slowest[:10],
        "truncated": False,
    }
    return _fit(summary, SUMMARY_LIMIT, f"reports/{payload.get('run_id')}/report.json")


def bound_groups(groups: list[dict[str, Any]], run_id: str) -> dict[str, Any]:
    visible = []
    for group in groups[:GROUP_LIMIT]:
        scenarios = group.get("scenarios")
        sample = scenarios[:10] if isinstance(scenarios, list) else []
        visible.append(
            {
                "group_id": group.get("group_id"),
                "title": group.get("title"),
                "count": group.get("count"),
                "scenarios": sample,
                "flaky": bool(group.get("flaky")),
                "flip_rate": group.get("flip_rate"),
            }
        )
    payload: dict[str, Any] = {"run_id": run_id, "groups": visible, "truncated": False}
    if len(groups) > GROUP_LIMIT:
        payload["truncated"] = True
        payload["full"] = f"reports/{run_id}/groups.json"
    return payload


def bound_evidence(
    payload: dict[str, Any], full: str, limit: int = EVIDENCE_LIMIT
) -> dict[str, Any]:
    if len(json.dumps(payload)) <= limit:
        return payload
    shrunk = dict(payload)
    logs = shrunk.get("logs")
    if isinstance(logs, dict):
        shrunk["logs"] = {
            str(container): lines[:5] if isinstance(lines, list) else []
            for container, lines in logs.items()
        }
    shrunk["truncated"] = True
    shrunk["full"] = full
    if len(json.dumps(shrunk)) > limit:
        shrunk["trace"] = None
        shrunk["infra"] = {}
    return shrunk


def load_groups(run_id: str) -> list[dict[str, Any]]:
    path = run_dir(run_id) / "groups.json"
    if not path.is_file():
        return []
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, list):
        return []
    return [item for item in loaded if isinstance(item, dict)]


def load_evidence(run_id: str, evidence_id: str) -> dict[str, Any] | None:
    path = evidence_file(run_id, evidence_id)
    if not path.is_file():
        return None
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        return None
    return bound_evidence(loaded, f"reports/{run_id}/evidence/{_safe(evidence_id)}.json")


def load_group_index(group_id: str) -> dict[str, Any] | None:
    path = group_index_file(group_id)
    if not path.is_file():
        return None
    loaded = json.loads(path.read_text(encoding="utf-8"))
    return loaded if isinstance(loaded, dict) else None


def service_map_view(service: str | None = None, map_name: str | None = None) -> dict[str, Any]:
    service_map = _load_map(name=map_name)
    if service is None:
        return {
            "services": sorted(service_map.services),
            "flows": service_map.flows,
        }
    try:
        entry = service_map.services[service]
    except KeyError:
        return {"error": f"unknown service {service!r}"}
    flows = [flow for flow in service_map.flows if service in flow]
    return {"service": service, "entry": entry.model_dump(), "flows": flows}


def write_analysis(run_id: str, markdown: str) -> dict[str, str]:
    directory = run_dir(run_id)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "analysis.md"
    path.write_text(markdown, encoding="utf-8")
    html = directory / "report.html"
    if html.is_file():
        text = html.read_text(encoding="utf-8")
        if "analysis.md" not in text:
            html.write_text(
                text.replace("</body>", '<p><a href="analysis.md">Analysis</a></p></body>'),
                encoding="utf-8",
            )
    return {"path": str(path)}


async def fetch_trace(trace_id: str) -> dict[str, object] | None:
    try:
        async with httpx.AsyncClient(timeout=2) as client:
            response = await client.get(f"{JAEGER}/api/traces/{trace_id}")
    except Exception:
        return None
    if response.status_code != 200:
        return None
    try:
        payload = response.json()
    except ValueError:
        return None
    return _summarize_trace(payload)


def _load_map(env: str | None = None, name: str | None = None) -> ServiceMap:
    """The map a run's environment names, else the project's map (config.load)."""
    from qa_mcp.config.load import environment_map, load_service_map

    return load_service_map(name or environment_map(env))


async def _logs(containers: list[str], since: float) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for container in containers:
        try:
            events = await docker_logs(container, since, limit=1000)
        except Exception:
            found[container] = []
            continue
        lines: list[str] = []
        for event in events:
            after = event.after or {}
            line = after.get("line")
            if isinstance(line, str):
                lines.append(line)
        found[container] = lines
    return found


async def _infra(containers: list[str]) -> dict[str, dict[str, object]]:
    found: dict[str, dict[str, object]] = {}
    for container in containers:
        try:
            health = await docker_health(container)
        except Exception:
            health = {"container": container, "status": "unknown"}
        found[container] = {"health": health}
    return found


def _summarize_trace(payload: object) -> dict[str, object] | None:
    if not isinstance(payload, dict):
        return None
    data = payload.get("data")
    if not isinstance(data, list) or not data:
        return None
    trace = data[0]
    if not isinstance(trace, dict):
        return None
    processes = trace.get("processes") if isinstance(trace.get("processes"), dict) else {}
    raw_spans = trace.get("spans")
    spans_raw = raw_spans if isinstance(raw_spans, list) else []
    spans: list[dict[str, object]] = []
    for item in spans_raw[:40]:
        if not isinstance(item, dict):
            continue
        process_id = str(item.get("processID") or "")
        process = processes.get(process_id) if isinstance(processes, dict) else None
        service = ""
        if isinstance(process, dict) and isinstance(process.get("serviceName"), str):
            service = process["serviceName"]
        duration = item.get("duration")
        duration_ms = (
            round(float(duration) / 1000, 3) if isinstance(duration, (int, float)) else None
        )
        error = False
        tags = item.get("tags")
        if isinstance(tags, list):
            error = any(
                isinstance(tag, dict) and tag.get("key") == "error" and tag.get("value") is True
                for tag in tags
            )
        parent = None
        refs = item.get("references")
        if isinstance(refs, list):
            for ref in refs:
                if isinstance(ref, dict) and ref.get("refType") == "CHILD_OF":
                    parent = ref.get("spanID")
        spans.append(
            {
                "service": service,
                "operation": item.get("operationName"),
                "duration_ms": duration_ms,
                "error": error,
                "parent": parent,
            }
        )
    if not spans:
        return None
    return {"spans": spans, "truncated": len(spans_raw) > 40}


def _fit(payload: dict[str, Any], limit: int, full: str) -> dict[str, Any]:
    if len(json.dumps(payload)) <= limit:
        return payload
    shrunk = dict(payload)
    groups = shrunk.get("groups")
    slowest = shrunk.get("slowest")
    if isinstance(groups, list):
        shrunk["groups"] = groups[:3]
    if isinstance(slowest, list):
        shrunk["slowest"] = slowest[:3]
    shrunk["truncated"] = True
    shrunk["full"] = full
    return shrunk


def _related(text: str, flows: list[str]) -> list[str]:
    return [flow for flow in flows if any(part and part in flow for part in re.split(r"\W+", text))]


_VERBS = {"writes", "publishes", "consumes"}
_OPS = {"INSERT", "UPDATE", "DELETE"}


def _entity(message: str) -> str:
    """The topic, table, key or subject an unmet expectation is about, read from the label
    shape the runner writes (no system-specific names)."""
    first = message.split(";", 1)[0].strip()
    words = first.split()
    if len(words) >= 2:
        head = words[0]
        if head == "journey":
            for index, word in enumerate(words[:-1]):
                if word in _VERBS:
                    target = words[index + 1]
                    return target.split(".", 1)[1] if word == "writes" and "." in target else target
        elif head in {"kafka", "nats", "rabbit", "redis", "logs"}:
            return words[1]
        elif len(words) >= 3 and words[2] in _OPS:
            return words[1]
    match = re.search(r"[A-Za-z][\w.-]*", first)
    return match.group(0) if match else "unknown"


def _elapsed(value: object) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    return 0


def _rank(line: str) -> int:
    upper = line.upper()
    if "ERROR" in upper or "PANIC" in upper:
        return 0
    if "WARN" in upper:
        return 1
    return 2


def _dicts(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, dict)]


def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _safe(evidence_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", evidence_id)
