"""MCP entrypoint. Tools stay deterministic; the agent plans and reads results."""

import hashlib
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from mcp.server.mcpserver import Context, MCPServer

from qa_mcp import __version__
from qa_mcp.analysis.evidence import (
    bound_groups,
    load_evidence,
    load_group_index,
    load_groups,
    run_summary,
    service_map_view,
    write_analysis,
)
from qa_mcp.analysis.flaky import attach_flaky
from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.config.models import Scenario, Step
from qa_mcp.config.validate import validate_scenario_text, validate_service_map_text
from qa_mcp.discovery.introspect import describe_schema as read_schema
from qa_mcp.discovery.introspect import list_containers as read_containers
from qa_mcp.discovery.introspect import list_topics as read_topics
from qa_mcp.discovery.introspect import list_vault_paths as read_vault_paths
from qa_mcp.discovery.scan import scan_repo as read_repo
from qa_mcp.engine.runs import get_engine
from qa_mcp.ext.contracts import check_contracts as read_contracts
from qa_mcp.ext.fuzz import run_schemathesis as run_fuzz
from qa_mcp.ext.inject import inject_failure as inject_container_failure
from qa_mcp.ext.security import run_security_checks as run_security
from qa_mcp.gitwatch.drift import check_drift as read_drift
from qa_mcp.gitwatch.patch import apply_map_patch as commit_map_patch
from qa_mcp.gitwatch.patch import propose_map_patch as store_map_patch
from qa_mcp.gitwatch.review import get_changes_for_review as read_changes
from qa_mcp.ids import validate_service
from qa_mcp.infra.docker import docker_health as read_docker_health
from qa_mcp.infra.docker import docker_logs as read_docker_logs
from qa_mcp.infra.docker import docker_stats as read_docker_stats
from qa_mcp.paths import run_dir
from qa_mcp.perf.runner import compare_saved, read_perf
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.guard import guarded
from qa_mcp.secrets.logging import configure_logging
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.asyncapi import load_asyncapi as load_asyncapi_spec
from qa_mcp.spec.openapi import bound_spec
from qa_mcp.spec.openapi import describe_endpoint as describe_endpoint_spec
from qa_mcp.spec.openapi import list_endpoints as list_endpoints_spec
from qa_mcp.spec.openapi import load_openapi as load_openapi_spec
from qa_mcp.watchers.base import Cursor
from qa_mcp.watchers.hub import get_hub, reveal

configure_logging()

_ARMS: dict[str, list[tuple[Any, Cursor]]] = {}
_STARTED = time.monotonic()


def _fingerprint() -> str:
    root = Path(__file__).parent
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*.py")):
        digest.update(str(path.relative_to(root)).encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()[:20]


_LOADED = _fingerprint()
_START_TIME = datetime.now(UTC).isoformat()

# mcp 2 renamed FastMCP to MCPServer. stdio is still the default transport.
mcp = MCPServer(
    "qa-mcp",
    version=__version__,
    instructions=(
        "For QA-MCP testing follow the qa_workflow prompt or qa-mcp skill. "
        "Confirm workspace and scope with health, map infrastructure, check secret aliases "
        "and readiness, verify each service, then inspect schemas and API/event contracts. "
        "Plan endpoint and role coverage before writes. Use isolated test identities and "
        "approved test OTP fixtures or sinks only. Trace each operation through committed "
        "data, broker, consumer, cache, logs and final state as applicable. Journal redacted "
        "steps in the project's reports directory. Missing proof is NOT VERIFIED, not PASS."
    ),
)


@mcp.tool()
@guarded
def health() -> dict[str, Any]:
    """Liveness: version, uptime and the state of opened watchers. `status` is "ok" while the
    server answers; `degraded` lists watchers that are reconnecting. Use `readiness` for the
    store / queue / worker checks."""
    from qa_mcp.paths import config_roots, project_root, reports_root

    watchers = get_hub().health()
    degraded = sorted(name for name, entry in watchers.items() if entry.get("state") != "running")
    return {
        "status": "ok",
        "version": __version__,
        "config_dirs": [str(path) for path in config_roots() or [project_root()]],
        "reports_dir": str(reports_root()),
        "started_at": _START_TIME,
        "source_fingerprint": _LOADED,
        "restart_required": _LOADED != _fingerprint(),
        "uptime_s": round(time.monotonic() - _STARTED, 1),
        "watchers": {name: entry.get("state") for name, entry in watchers.items()},
        "degraded": degraded,
    }


@mcp.tool()
@guarded
async def readiness() -> dict[str, Any]:
    """Can tests run and be trusted now? Checks the store, the job queue, the worker pool and
    every opened watcher (state, last error, disconnect gaps, buffer use). `ready` is false
    while any of them is down: wait, or expect `infra` results."""
    from qa_mcp.readiness import readiness as check

    return await check()


@mcp.tool()
@guarded
def validate_scenario(yaml_text: str) -> dict[str, object]:
    """Validate a scenario YAML document. Returns ok or errors with field paths."""
    return validate_scenario_text(yaml_text)


@mcp.tool()
@guarded
def validate_service_map(yaml_text: str) -> dict[str, object]:
    """Validate a service map YAML document. Returns ok or errors with field paths."""
    return validate_service_map_text(yaml_text)


@mcp.tool()
@guarded
def check_secrets(env: str) -> dict[str, object]:
    """Resolve secret refs for an environment. Returns status per alias, never values."""
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.INTROSPECT)
    resolver = SecretResolver()
    report: dict[str, object] = {}
    for alias, ref in environment.secrets.items():
        try:
            resolver.resolve(ref)
        except KeyError:
            report[alias] = "missing"
        except Exception as exc:
            report[alias] = f"error: {REDACTOR.scrub(str(exc))}"
        else:
            report[alias] = "resolved"
    return report


@mcp.tool()
@guarded
def load_openapi(service: str, source: str) -> dict[str, Any]:
    """Load an OpenAPI document for a service. Returns the endpoint count and warnings."""
    validate_service(service)
    return load_openapi_spec(service, source)


@mcp.tool()
@guarded
def list_endpoints(service: str, filter: str | None = None) -> dict[str, Any]:
    """List loaded endpoints as 'METHOD path — summary', capped at 200."""
    validate_service(service)
    return list_endpoints_spec(service, filter)


@mcp.tool()
@guarded
def describe_endpoint(service: str, method: str, path: str) -> dict[str, Any]:
    """Describe one endpoint. Large schemas are truncated."""
    validate_service(service)
    return describe_endpoint_spec(service, method, path)


@mcp.tool()
@guarded
async def run_step(env: str, step_yaml: str, vars: dict[str, Any] | None = None) -> dict[str, Any]:
    """Run a single scenario step. Useful while authoring a scenario."""
    environment = load_environment(env)
    loaded = yaml.safe_load(step_yaml)
    step = Step.model_validate(loaded)
    from qa_mcp.policy import require, scenario_action

    require(environment, scenario_action(load_scenario_from_step(step, vars or {})))
    if step.expect.schema_ and step.service:
        base = environment.base_urls[step.service].rstrip("/")
        source = environment.spec_sources.get(step.service)
        if bound_spec(step.service, base, source) is None:
            load_openapi_spec(step.service, source or f"{base}/openapi.json")
    scenario = load_scenario_from_step(step, vars or {})
    result = await execute_scenario(scenario, environment, SecretResolver())
    return result.model_dump(mode="json")


@mcp.tool()
@guarded
async def run_scenario(env: str, scenario_path: str) -> dict[str, Any]:
    """Run ONE scenario synchronously (for authoring/debugging). Use start_run for suites."""
    environment = load_environment(env)
    scenario = load_scenario(scenario_path)
    from qa_mcp.policy import require, scenario_action

    require(environment, scenario_action(scenario))
    for service, base in environment.base_urls.items():
        load_openapi_spec(service, f"{base.rstrip('/')}/openapi.json")
    result = await execute_scenario(scenario, environment, SecretResolver())
    return result.model_dump(mode="json")


@mcp.tool()
@guarded
async def start_run(
    suite: str, env: str, wait_seconds: float = 0, ctx: Context | None = None
) -> dict[str, Any]:
    """Start a suite run; execution is handled by qa-mcp. With wait_seconds > 0 (max 900),
    wait for it with progress updates and include the summary when it finishes; otherwise
    return the run_id immediately (then use wait_for_run or run_status)."""
    started = await get_engine().start(suite, env, triggered_by="ai")
    if wait_seconds <= 0:
        return started
    waited = await _wait(str(started["run_id"]), wait_seconds, ctx)
    return {**started, **waited}


MAX_WAIT_SECONDS = 900.0


async def _wait(run_id: str, timeout_seconds: float, ctx: Context | None) -> dict[str, Any]:
    async def progress(snapshot: dict[str, Any]) -> None:
        if ctx is None:
            return
        try:
            await ctx.report_progress(
                float(snapshot["done"]),
                float(snapshot["total"]) or None,
                f"{snapshot['done']}/{snapshot['total']} done, {snapshot['failed']} failed",
            )
        except Exception:
            return

    timeout = max(0.0, min(float(timeout_seconds), MAX_WAIT_SECONDS))
    snapshot = await get_engine().wait_until_done(run_id, timeout, on_progress=progress)
    if not snapshot["finished"]:
        snapshot["next"] = "still running; call wait_for_run again with the same run_id"
        return snapshot
    payload = await get_engine().report_payload(run_id)
    snapshot["summary"] = run_summary(payload, load_groups(run_id))
    return snapshot


@mcp.tool()
@guarded
async def wait_for_run(
    run_id: str, timeout_seconds: float = 300, ctx: Context | None = None
) -> dict[str, Any]:
    """Wait for a run to finish (up to timeout_seconds, max 900) with progress updates.
    Returns the summary when finished; if `finished` is false, call it again."""
    return await _wait(run_id, timeout_seconds, ctx)


@mcp.tool()
@guarded
async def run_status(
    run_id: str, wait_seconds: float = 0, ctx: Context | None = None
) -> dict[str, Any]:
    """Return done, passed, failed, remaining, elapsed, and ETA. Optionally wait for a change."""

    async def _progress(snapshot: dict[str, Any]) -> None:
        if ctx is None:
            return
        try:
            await ctx.report_progress(float(snapshot["done"]), float(snapshot["total"]))
        except Exception:
            return

    return await get_engine().status(run_id, wait_seconds, on_progress=_progress)


@mcp.tool()
@guarded
async def cancel_run(run_id: str) -> dict[str, Any]:
    """Stop workers from taking new jobs and cancel in-flight scenarios."""
    return await get_engine().cancel(run_id)


@mcp.resource("report://{run_id}/summary")
async def report_summary(run_id: str) -> str:
    """Short markdown summary of a run."""
    return await get_engine().summary(run_id)


@mcp.resource("report://{run_id}/analysis")
async def report_analysis(run_id: str) -> str:
    """The analysis markdown written for a run, when one has been saved."""
    path = run_dir(run_id) / "analysis.md"
    if not path.is_file():
        return "No analysis has been written for this run."
    return path.read_text(encoding="utf-8")


@mcp.tool()
@guarded
async def get_run_summary(run_id: str) -> dict[str, Any]:
    """Totals, pass rate, top failure groups, and the slowest steps. About 2 KB."""
    payload = await get_engine().report_payload(run_id)
    return run_summary(payload, load_groups(run_id))


@mcp.tool()
@guarded
async def get_failure_groups(run_id: str) -> dict[str, Any]:
    """Failure groups for a run: title, count, and a sample of scenarios. At most 50."""
    engine = get_engine()
    await engine._ensure()
    groups = await attach_flaky(engine.store, run_id, load_groups(run_id))
    return bound_groups(groups, run_id)


@mcp.tool()
@guarded
async def get_failure_evidence(group_id: str, n: int = 1) -> dict[str, Any]:
    """Evidence for up to 3 examples of a failure group. About 8 KB each."""
    found = load_group_index(group_id)
    if found is None:
        return {"error": f"unknown group {group_id}"}
    group = found.get("group") if isinstance(found.get("group"), dict) else {}
    run_id = str(found.get("run_id") or "")
    ids = group.get("example_evidence_ids") if isinstance(group, dict) else []
    chosen = [str(item) for item in ids][: max(0, min(n, 3))] if isinstance(ids, list) else []
    examples = []
    for evidence_id in chosen:
        evidence = load_evidence(run_id, evidence_id)
        if evidence is not None:
            examples.append(evidence)
    return {"group_id": group_id, "run_id": run_id, "examples": examples}


@mcp.tool()
@guarded
def plan_journey(
    service: str, call: str, map_name: str | None = None, depth: int = 5
) -> dict[str, Any]:
    """Show the hops a `journey: auto` step would follow for `service` + `call` (e.g.
    "POST /orders"), from the service map. Nothing is executed."""
    from qa_mcp.journey.planner import plan
    from qa_mcp.journey.run import load_map

    validate_service(service)
    planned = plan(load_map(map_name), service, call, max(1, min(depth, 20)))
    return {
        "route": planned.route,
        "hops": [
            {"id": hop.id, "parent": hop.parent, "label": hop.label, "depth": hop.depth}
            for hop in planned.hops[:100]
        ],
        "notes": planned.notes,
    }


@mcp.tool()
@guarded
def get_journey(run_id: str, scenario: str, step: str) -> dict[str, Any]:
    """Hop-by-hop journey timeline for one step of a finished run (capped at 100 hops)."""
    import json

    path = run_dir(run_id) / "report.json"
    if not path.is_file():
        return {"ok": False, "error": f"run {run_id} has no report yet"}
    payload = json.loads(path.read_text(encoding="utf-8"))
    for item in payload.get("scenarios", []):
        if item.get("scenario") != scenario:
            continue
        for found in item.get("steps", []):
            if found.get("name") == step:
                hops = list(found.get("journey") or [])
                first = next(
                    (h for h in hops if h.get("status") in {"failed", "timeout", "still_running"}),
                    None,
                )
                return {"ok": True, "first_failed": first, "hops": hops[:100]}
    return {"ok": False, "error": f"no step {step!r} in scenario {scenario!r}"}


@mcp.tool()
@guarded
async def discover_auth(service: str, env: str | None = None) -> dict[str, Any]:
    """How `service` authenticates, from its loaded OpenAPI: schemes, which endpoints need
    them, the login route, and a draft `security:` environment section (secret refs only).
    With `env`, also calls one secured GET without credentials to confirm it is enforced."""
    from qa_mcp.discovery.auth import discover_auth as describe
    from qa_mcp.discovery.auth import probe_auth
    from qa_mcp.policy import Action, require

    validate_service(service)
    found = describe(service)
    if env is not None:
        environment = load_environment(env)
        require(environment, Action.READ_REQUESTS)
        found["live"] = await probe_auth(service, environment.base_urls[service])
    return found


@mcp.tool()
@guarded
def propose_journeys(
    service: str, repo: str | None = None, map_name: str | None = None
) -> dict[str, Any]:
    """Draft `routes` / `on_consume` entries for `service` from its OpenAPI, AsyncAPI roles,
    declared tables, and (with `repo`, a service-map repos key) producer/listener code.
    Returns a JSON Patch to review and pass to propose_map_patch. Nothing is applied."""
    from qa_mcp.discovery.journeys import propose_journeys as draft
    from qa_mcp.journey.run import load_map

    validate_service(service)
    hits = read_repo(repo)["hits"] if repo else []
    return draft(load_map(map_name), service, hits)


@mcp.tool()
@guarded
def get_service_map(service: str | None = None, map_name: str | None = None) -> dict[str, Any]:
    """Service map entries and the flows that mention them. The map is `map_name`, else your
    project's service-map.yaml (QA_MCP_CONFIG_ROOTS), else the bundled example."""
    if service is not None:
        validate_service(service)
    return service_map_view(service, map_name)


@mcp.tool()
@guarded
def write_report(run_id: str, markdown: str) -> dict[str, str]:
    """Save an analysis markdown report and link it from the HTML report."""
    return write_analysis(run_id, markdown)


@mcp.tool()
@guarded
async def run_load_test(load_test: str, env: str) -> dict[str, Any]:
    """Start a k6 load test. Refused unless the environment allows load and is not production."""
    return await get_engine().start_load(load_test, env, triggered_by="ai")


@mcp.tool()
@guarded
def get_perf_summary(run_id: str) -> dict[str, Any]:
    """Per-step percentiles, thresholds, bottleneck, regressions, and consumer lag."""
    return read_perf(run_id)


@mcp.tool()
@guarded
async def set_baseline(
    run_id: str, ctx: Context | None = None, approval_id: str | None = None
) -> dict[str, Any]:
    """Store this run's per-step p95 as the baseline after a person approves it."""
    return await get_engine().set_baseline(run_id, ctx, approval_id)


@mcp.tool()
@guarded
def compare_runs(run_a: str, run_b: str) -> dict[str, Any]:
    """Per-step p95 deltas for two perf runs."""
    return compare_saved(run_a, run_b)


@mcp.tool()
@guarded
async def list_containers(env: str) -> dict[str, Any]:
    """List containers: name, image, status, and health. Capped."""
    return await read_containers(env)


@mcp.tool()
@guarded
async def list_topics(env: str, prefix: str | None = None) -> dict[str, Any]:
    """List Kafka topics with partition counts and consumer groups. Capped."""
    return await read_topics(env, prefix)


@mcp.tool()
@guarded
async def describe_schema(env: str, source: str, table: str | None = None) -> dict[str, Any]:
    """Describe tables and columns for a postgres or mongo connection. Capped."""
    return await read_schema(env, source, table)


@mcp.tool()
@guarded
def list_vault_paths(env: str, prefix: str) -> dict[str, Any]:
    """List Vault path names under a prefix. Values are never read."""
    return read_vault_paths(env, prefix)


@mcp.tool()
@guarded
def scan_repo(repo: str, path_glob: str | None = None) -> dict[str, Any]:
    """Return a depth-limited file tree and wiring snippets. Capped at 200 hits."""
    return read_repo(repo, path_glob)


@mcp.tool()
@guarded
def load_asyncapi(service: str, source: str) -> dict[str, Any]:
    """Load AsyncAPI channels and suggest publishes and consumes. Registers payload schemas."""
    validate_service(service)
    return load_asyncapi_spec(service, source)


@mcp.tool()
@guarded
def get_changes_for_review(service: str = "all", map_path: str | None = None) -> dict[str, Any]:
    """Return classified changes since each service's last_analyzed_sha. Hunks are capped."""
    if service != "all":
        validate_service(service)
    return read_changes(service, map_path)


@mcp.tool()
@guarded
def propose_map_patch(
    service: str,
    json_patch: str,
    rationale: str,
    map_path: str | None = None,
    sha: str = "",
) -> dict[str, Any]:
    """Validate a JSON Patch against the service map and store it. Does not apply it."""
    validate_service(service)
    return store_map_patch(service, json_patch, rationale, map_path, sha)


@mcp.tool()
@guarded
def apply_map_patch(patch_id: str, approval_id: str | None = None) -> dict[str, Any]:
    """Apply a stored map patch after a person approves that patch, then commit the map."""
    return commit_map_patch(patch_id, approval_id)


@mcp.tool()
@guarded
async def check_drift(env: str, map_path: str | None = None) -> dict[str, Any]:
    """Report containers, topics, and tables on the map that are missing in the environment."""
    return await read_drift(env, map_path)


@mcp.prompt()
def qa_workflow() -> str:
    """Plan and verify distributed workflows, including authentication and evidence reporting."""
    skill = Path(__file__).parent / "skills" / "qa-mcp" / "SKILL.md"
    return skill.read_text(encoding="utf-8").split("\n---\n", 1)[-1].strip()


@mcp.prompt()
def analyze_run(run_id: str) -> str:
    """Ask the agent to name the failing service and likely cause for a run."""
    return (
        f"You are a QA analyst. For run {run_id}:\n"
        "1. Call get_run_summary.\n"
        "2. For each failure group, largest first, up to 5, call get_failure_evidence.\n"
        "3. Use get_service_map to trace the flow across services.\n"
        "4. For each group report symptom, failing service, quoted evidence,\n"
        "   likely root cause, confidence (high/med/low), and the next check.\n"
        "5. Groups with flaky: true are separate from real defects.\n"
        "   Report their flip_rate and do not treat a retry pass as a new bug.\n"
        "Do not invent evidence; say 'unknown' when evidence is insufficient.\n"
        "For journey failures (effects starting with 'journey'), call get_journey and name the\n"
        "FIRST failed hop, the service that owns it, and the mismatch or timeout detail.\n"
        "Hops after it are 'skipped' because of it, not separate defects.\n"
        "Failures of kind 'infra' (and runs with status 'error') mean qa-mcp could not watch a\n"
        "dependency (disconnected, buffer overflow, unreadable offsets). They are NOT defects of\n"
        "the system under test: list them separately as environment problems, call health,\n"
        "and recommend a re-run once the dependency is healthy.\n"
        "6. Call write_report with that analysis so it is saved on the run."
    )


@mcp.prompt()
def triage_failure_group(group_id: str) -> str:
    """Ask the agent to work through one failure group."""
    return (
        f"You are a QA analyst. For failure group {group_id}:\n"
        "1. Call get_failure_evidence with n=3.\n"
        "2. Use get_service_map for every service named in the evidence.\n"
        "3. Report symptom, failing service, quoted evidence, likely root cause,\n"
        "   confidence, and the next check.\n"
        "Do not invent evidence; say 'unknown' when evidence is insufficient."
    )


@mcp.tool()
@guarded
async def arm_watchers(env: str, spec: str) -> dict[str, Any]:
    """Arm watchers for a YAML map of connection name to entities. Returns a cursor id."""
    environment = load_environment(env)
    from qa_mcp.policy import Action, require

    require(environment, Action.INTROSPECT)
    loaded = yaml.safe_load(spec) or {}
    if not isinstance(loaded, dict):
        raise ValueError("spec must be a YAML map of connection name to entities")
    resolver = SecretResolver()
    hub = get_hub()
    armed: list[tuple[Any, Cursor]] = []
    for name, entities in loaded.items():
        connection = environment.connections[str(name)]
        names = [str(item) for item in entities] if isinstance(entities, list) else []
        try:
            if connection.kind == "mongo":
                mongo = await hub.open_mongo(str(name), environment, resolver)
                armed.append((mongo, await mongo.arm(names)))
            elif connection.kind == "kafka":
                kafka = await hub.open_kafka(environment, resolver)
                armed.append((kafka, await kafka.arm(names)))
            elif connection.kind == "redis":
                redis = await hub.open_redis(environment, resolver)
                armed.append((redis, await redis.arm(names)))
            elif connection.kind == "postgres":
                postgres = await hub.open_postgres(str(name), environment, resolver)
                armed.append((postgres, await postgres.arm(names)))
            elif connection.kind == "mysql":
                mysql = await hub.open_mysql(str(name), environment, resolver)
                armed.append((mysql, await mysql.arm(names)))
            elif connection.kind in {"oracle", "oracle_poll"}:
                oracle = await hub.open_oracle(str(name), environment, resolver)
                armed.append((oracle, await oracle.arm(names)))
            elif connection.kind == "cdc":
                cdc = await hub.open_cdc(str(name), environment, resolver)
                armed.append((cdc, await cdc.arm(names)))
            elif connection.kind == "nats":
                nats_watcher = await hub.open_nats(environment, resolver)
                armed.append((nats_watcher, await nats_watcher.arm(names)))
            elif connection.kind == "rabbit":
                rabbit = await hub.open_rabbit(environment, resolver)
                armed.append((rabbit, await rabbit.arm(names)))
            else:
                raise ValueError(f"connection {name} kind {connection.kind} cannot be armed")
        except Exception as exc:
            shown = reveal(connection.url, environment, resolver)
            raise RuntimeError(f"watcher {name} failed for {shown}: {exc}") from exc
    cursor_id = uuid.uuid4().hex
    _ARMS[cursor_id] = armed
    return {"cursor_id": cursor_id}


@mcp.tool()
@guarded
async def collect_changes(cursor_id: str, wait_seconds: float = 0) -> dict[str, Any]:
    """Return change events since a cursor, grouped by entity and capped at 100."""
    try:
        armed = _ARMS[cursor_id]
    except KeyError as exc:
        raise KeyError(f"unknown cursor {cursor_id}") from exc
    if wait_seconds > 0:
        import asyncio

        await asyncio.sleep(wait_seconds)
    grouped: dict[str, list[dict[str, Any]]] = {}
    until = datetime.now(UTC)
    for watcher, cursor in armed:
        for event in await watcher.collect(cursor, until):
            grouped.setdefault(event.entity, [])
            if sum(len(items) for items in grouped.values()) < 100:
                grouped[event.entity].append(event.model_dump(mode="json"))
    return {"cursor_id": cursor_id, "events": grouped}


@mcp.tool()
@guarded
async def docker_logs(
    container: str, since: str, pattern: str | None = None, limit: int = 200
) -> dict[str, Any]:
    """Read container logs since a unix timestamp. Lines are truncated and capped."""
    events = await read_docker_logs(container, float(since), pattern, limit)
    return {"container": container, "lines": [event.model_dump(mode="json") for event in events]}


@mcp.tool()
@guarded
async def docker_health(container: str) -> dict[str, str]:
    """Return a container's Docker health status."""
    return await read_docker_health(container)


@mcp.tool()
@guarded
async def docker_stats(container: str) -> dict[str, object]:
    """CPU and memory for one container, from two Docker stat samples."""
    return await read_docker_stats(container)


@mcp.tool()
@guarded
async def run_schemathesis(
    service: str,
    env: str,
    max_examples: int = 50,
    checks: str = "all",
    path: str | None = None,
) -> dict[str, Any]:
    """Fuzz a service from its OpenAPI document. Failures use kind fuzz."""
    validate_service(service)
    return await run_fuzz(service, env, max_examples, checks, path)


@mcp.tool()
@guarded
def check_contracts(
    old_text: str,
    new_text: str,
    kind: str = "asyncapi",
    consumer: str = "",
) -> dict[str, object]:
    """Report breaking OpenAPI, AsyncAPI, or Pact changes. Name the consumer when one is known."""
    return read_contracts(old_text, new_text, kind, consumer)


@mcp.tool()
@guarded
async def inject_failure(
    env: str,
    container: str,
    action: str,
    duration: str,
    ctx: Context | None = None,
    approval_id: str | None = None,
) -> dict[str, object]:
    """Stop, pause, restart, or delay a container, then restore it. Refused on production."""
    return await inject_container_failure(env, container, action, duration, ctx, approval_id)


@mcp.tool()
@guarded
async def run_security_checks(service: str, env: str) -> dict[str, Any]:
    """Check missing auth, IDOR, mass assignment, and verbose errors."""
    validate_service(service)
    return await run_security(service, env)


def load_scenario_from_step(step: Step, variables: dict[str, Any]) -> Scenario:
    return Scenario(scenario=step.name, vars=variables, steps=[step])


def main() -> None:
    """Entry point for the `qa-mcp` script: serve MCP over stdio, or over streamable HTTP
    with a bearer token when QA_MCP_TRANSPORT=http (see qa_mcp/http_transport.py).

    SIGTERM stops the server like Ctrl-C. On the way out, runs this process was driving are
    finished as `error` ("aborted: ...") instead of staying `running` forever."""
    import signal

    def _terminate(signum: int, _frame: object) -> None:
        raise SystemExit(128 + signum)

    import os

    transport = os.environ.get("QA_MCP_TRANSPORT", "stdio").lower()
    if transport not in {"stdio", "http"}:
        raise SystemExit(f"QA_MCP_TRANSPORT must be stdio or http, not {transport!r}")
    if transport == "stdio":
        from qa_mcp.paths import initialize_workspace

        initialize_workspace()
    if transport == "http":
        from qa_mcp.http_transport import HttpConfigError, settings

        try:
            settings()  # fail before anything starts
        except HttpConfigError as exc:
            raise SystemExit(str(exc)) from exc

    previous = signal.signal(signal.SIGTERM, _terminate)
    _start_retention()
    try:
        if transport == "http":
            from qa_mcp.http_transport import serve

            serve(mcp)
        else:
            mcp.run()
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous)
        _shutdown()


def _start_retention() -> None:
    """Prune old run reports in the background (QA_MCP_RETENTION*, see reports/prune.py)."""
    import threading

    import structlog

    from qa_mcp.reports.prune import auto_prune

    log = structlog.get_logger("qa_mcp.server")

    def work() -> None:
        try:
            result = auto_prune()
        except Exception as exc:
            log.warning("retention_failed", error=str(exc))
            return
        if result is not None:
            deleted = result.get("deleted")
            log.info(
                "retention_done",
                deleted=len(deleted) if isinstance(deleted, list) else 0,
                skipped=result.get("skipped"),
            )

    threading.Thread(target=work, name="qa-mcp-retention", daemon=True).start()


def _shutdown() -> None:
    import asyncio

    from qa_mcp.engine.runs import OWNER, abort_runs
    from qa_mcp.store.db import Store

    async def finish() -> None:
        store = Store()  # a fresh engine: the server's event loop is gone
        try:
            await store.init()  # a server that never ran anything has no tables yet
            await abort_runs(store, "qa-mcp server stopped", only_owner=OWNER)
        finally:
            await store.engine.dispose()

    try:
        asyncio.run(finish())
    except Exception as exc:  # never mask the exit reason
        import structlog

        structlog.get_logger("qa_mcp.server").warning("shutdown_cleanup_failed", error=str(exc))


if __name__ == "__main__":
    main()
