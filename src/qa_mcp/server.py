"""MCP entrypoint. Tools stay deterministic; the agent plans and reads results."""

from typing import Any

import yaml
from mcp.server.mcpserver import Context, MCPServer

from qa_mcp import __version__
from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.config.models import Scenario, Step
from qa_mcp.config.validate import validate_scenario_text, validate_service_map_text
from qa_mcp.engine.runs import get_engine
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.guard import guarded
from qa_mcp.secrets.logging import configure_logging
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import SPECS
from qa_mcp.spec.openapi import describe_endpoint as describe_endpoint_spec
from qa_mcp.spec.openapi import list_endpoints as list_endpoints_spec
from qa_mcp.spec.openapi import load_openapi as load_openapi_spec

configure_logging()

# mcp 2 renamed FastMCP to MCPServer. stdio is still the default transport.
mcp = MCPServer("qa-mcp", version=__version__)


@mcp.tool()
@guarded
def health() -> dict[str, str]:
    """Return qa-mcp version and status."""
    return {"status": "ok", "version": __version__}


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
    return load_openapi_spec(service, source)


@mcp.tool()
@guarded
def list_endpoints(service: str, filter: str | None = None) -> dict[str, Any]:
    """List loaded endpoints as 'METHOD path — summary', capped at 200."""
    return list_endpoints_spec(service, filter)


@mcp.tool()
@guarded
def describe_endpoint(service: str, method: str, path: str) -> dict[str, Any]:
    """Describe one endpoint. Large schemas are truncated."""
    return describe_endpoint_spec(service, method, path)


@mcp.tool()
@guarded
async def run_step(env: str, step_yaml: str, vars: dict[str, Any] | None = None) -> dict[str, Any]:
    """Run a single scenario step. Useful while authoring a scenario."""
    environment = load_environment(env)
    loaded = yaml.safe_load(step_yaml)
    step = Step.model_validate(loaded)
    if step.expect.schema_ and step.service and step.service not in SPECS:
        base = environment.base_urls[step.service].rstrip("/")
        load_openapi_spec(step.service, f"{base}/openapi.json")
    scenario = load_scenario_from_step(step, vars or {})
    result = await execute_scenario(scenario, environment, SecretResolver())
    return result.model_dump(mode="json")


@mcp.tool()
@guarded
async def run_scenario(env: str, scenario_path: str) -> dict[str, Any]:
    """Run ONE scenario synchronously (for authoring/debugging). Use start_run for suites."""
    environment = load_environment(env)
    scenario = load_scenario(scenario_path)
    for service, base in environment.base_urls.items():
        load_openapi_spec(service, f"{base.rstrip('/')}/openapi.json")
    result = await execute_scenario(scenario, environment, SecretResolver())
    return result.model_dump(mode="json")


@mcp.tool()
@guarded
async def start_run(suite: str, env: str, ctx: Context | None = None) -> dict[str, Any]:
    """Start a suite run. Returns run_id immediately; execution is handled by qa-mcp."""
    del ctx
    return await get_engine().start(suite, env, triggered_by="ai")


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


def load_scenario_from_step(step: Step, variables: dict[str, Any]) -> Scenario:
    return Scenario(scenario=step.name, vars=variables, steps=[step])
