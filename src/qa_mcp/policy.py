"""What an environment is allowed to do. Production stays read-only unless it opts in."""

from enum import StrEnum

from qa_mcp.config.models import Environment, Scenario, Step


class Action(StrEnum):
    INTROSPECT = "introspect"
    READ_REQUESTS = "read_requests"
    WRITE_REQUESTS = "write_requests"
    FUZZ = "fuzz"
    SECURITY = "security"
    LOAD = "load"
    CHAOS = "chaos"


# None means the tool decides from the scenario (GET versus anything else).
TOOL_ACTIONS: dict[str, Action | None] = {
    "check_secrets": Action.INTROSPECT,
    "run_step": None,
    "run_scenario": None,
    "start_run": None,
    "run_load_test": Action.LOAD,
    "list_containers": Action.INTROSPECT,
    "list_topics": Action.INTROSPECT,
    "describe_schema": Action.INTROSPECT,
    "list_vault_paths": Action.INTROSPECT,
    "check_drift": Action.INTROSPECT,
    "arm_watchers": Action.INTROSPECT,
    "docker_logs": Action.INTROSPECT,
    "docker_health": Action.INTROSPECT,
    "docker_stats": Action.INTROSPECT,
    "run_schemathesis": Action.FUZZ,
    "inject_failure": Action.CHAOS,
    "run_security_checks": Action.SECURITY,
    "discover_auth": Action.READ_REQUESTS,
}


def require(environment: Environment, action: Action) -> None:
    """Raise PermissionError when this environment may not perform the action."""
    if environment.is_production:
        if action is Action.INTROSPECT:
            return
        if action is Action.READ_REQUESTS and environment.allow_production_reads:
            return
        raise PermissionError(
            f"environment {environment.name!r} is production; {action.value} is refused"
        )
    if action is Action.LOAD and not environment.allow_load:
        raise PermissionError(
            f"environment {environment.name!r} does not allow load tests "
            "(allow_load must be true and is_production must be false)"
        )
    if action is Action.CHAOS and not environment.allow_chaos:
        raise PermissionError(f"environment {environment.name!r} does not allow chaos")


def scenario_action(scenario: Scenario) -> Action:
    """READ when every step, teardown and HTTP probe only reads. Anything else writes."""
    steps = [*scenario.steps, *scenario.teardown]
    if (
        scenario.chaos is None
        and steps
        and all(_method(step) == "GET" and _probes_read(step) for step in steps)
    ):
        return Action.READ_REQUESTS
    return Action.WRITE_REQUESTS


def _probes_read(step: Step) -> bool:
    """HTTP probes send real requests too. POST searches count as writes: a method is all we
    can judge by. SQL probes run in read-only transactions."""
    return all(
        probe.http is None or probe.http.method.upper() in {"GET", "HEAD"}
        for probe in step.expect.probe
    )


def _method(step: Step) -> str:
    if step.protocol in {"ws", "tcp"} and step.send:
        return "SEND"  # sending on a socket may change state: treat as a write
    return step.call.split(" ", 1)[0].upper()
