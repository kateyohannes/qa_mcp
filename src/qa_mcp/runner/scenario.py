"""Run scenario steps in order, then always run teardown."""

import time
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from qa_mcp.config.models import Environment, Scenario, Step
from qa_mcp.runner.infra import kind_for
from qa_mcp.runner.models import Failure, RedactedRequest, ScenarioResult, StepResult
from qa_mcp.runner.side_effects import arm_side_effects, collect_side_effects, has_side_effects
from qa_mcp.runner.step import client, execute_step
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import SPECS, LoadedSpec


async def execute_scenario(
    scenario: Scenario,
    environment: Environment,
    resolver: SecretResolver,
    stop: Callable[[], Awaitable[bool]] | None = None,
) -> ScenarioResult:
    from qa_mcp.runner.side_effects import DLQ_TEMPLATE
    from qa_mcp.runner.waits import WITHIN_SCALE

    # Per task: concurrent scenarios on other environments don't share these.
    DLQ_TEMPLATE.set(environment.kafka_dlq)
    WITHIN_SCALE.set(environment.within_scale)
    started = time.perf_counter()
    context: dict[str, Any] = dict(scenario.vars)
    steps: list[StepResult] = []
    ok = True

    def secret(alias: str) -> str:
        try:
            ref = environment.secrets[alias]
        except KeyError as exc:
            raise KeyError(f"secret {alias!r} is not on environment {environment.name}") from exc
        return resolver.resolve(ref)

    async with client(environment) as http:
        try:
            for step in scenario.steps:
                if stop is not None and await stop():
                    ok = False
                    break
                restore = None
                if scenario.chaos is not None and step.name == scenario.chaos.at_step:
                    from qa_mcp.ext.inject import begin_outage

                    try:
                        restore = await begin_outage(environment, scenario.chaos)
                    except PermissionError as exc:
                        steps.append(
                            StepResult(
                                name=step.name,
                                ok=False,
                                failures=[Failure(kind="error", detail=str(exc))],
                                request=RedactedRequest(
                                    method="CHAOS", url=scenario.chaos.container
                                ),
                            )
                        )
                        ok = False
                        if not scenario.continue_on_failure:
                            break
                        continue
                try:
                    result = await _one(step, environment, context, http, secret, resolver)
                finally:
                    if restore is not None:
                        await restore()
                steps.append(result)
                if not result.ok:
                    ok = False
                    if not scenario.continue_on_failure:
                        break
        finally:
            for step in scenario.teardown:
                result = await _one(step, environment, context, http, secret, resolver)
                steps.append(result)
                if not result.ok:
                    ok = False
    return ScenarioResult(
        scenario=scenario.scenario,
        ok=ok,
        steps=steps,
        duration_ms=round((time.perf_counter() - started) * 1000, 3),
    )


async def _one(
    step: Step,
    environment: Environment,
    context: dict[str, Any],
    http: httpx.AsyncClient,
    secret: Callable[[str], str],
    resolver: SecretResolver,
) -> StepResult:
    armed = None
    journey = None
    if step.journey == "auto":
        from qa_mcp.journey.run import prepare

        try:
            journey = await prepare(step, environment, resolver, context, secret)
        except Exception as exc:
            return StepResult(
                name=step.name,
                ok=False,
                failures=[Failure(kind=kind_for(exc), detail=f"journey: {exc}")],
                request=RedactedRequest(method="", url=""),
            )
    if has_side_effects(step):
        try:
            armed = await arm_side_effects(step, environment, resolver, context, secret)
        except Exception as exc:
            return StepResult(
                name=step.name,
                ok=False,
                failures=[Failure(kind=kind_for(exc), detail=str(exc))],
                request=RedactedRequest(method="", url=""),
            )
    try:
        base_url = _base_url(environment, step)
    except Exception as exc:
        return StepResult(
            name=step.name,
            ok=False,
            failures=[Failure(kind="error", detail=str(exc))],
            request=RedactedRequest(method="", url=""),
        )
    spec: LoadedSpec | None = SPECS.get(step.service) if step.service else None
    if spec is None and len(SPECS) == 1 and len(environment.base_urls) == 1:
        spec = next(iter(SPECS.values()))
    capture: dict[str, object] = {}
    seen_codes: set[str] | None = None
    if step.capture_code is not None:
        from qa_mcp.runner import codes

        try:
            seen_codes = await codes.before(
                step.capture_code, environment, resolver, context, secret
            )
        except Exception as exc:
            return StepResult(
                name=step.name,
                ok=False,
                failures=[Failure(kind=kind_for(exc), detail=f"capture_code: {exc}")],
                request=RedactedRequest(method="", url=""),
            )
    started = time.monotonic()
    if step.protocol != "http":
        from qa_mcp.runner.stream import execute_stream_step

        result = await execute_stream_step(
            step,
            base_url=base_url,
            context=context,
            secret=secret,
            capture=capture,
            correlation=environment.correlation,
        )
    else:
        result = await execute_step(
            step,
            base_url=base_url,
            context=context,
            client=http,
            spec=spec,
            secret=secret,
            capture=capture,
            correlation=environment.correlation,
        )
    if armed is not None:
        await collect_side_effects(armed, step, result, environment, context, secret)
    if step.capture_code is not None and seen_codes is not None and result.ok:
        from qa_mcp.runner import codes

        code = await codes.after(
            step.capture_code, environment, resolver, context, secret, seen_codes
        )
        if code is None:
            result.failures.append(
                Failure(
                    kind="error",
                    detail=f"capture_code: no new code in {step.capture_code.connection} "
                    f"within {step.capture_code.within}",
                )
            )
            result.ok = False
    if step.expect.probe and not [f for f in result.failures if f.kind in {"status", "error"}]:
        from qa_mcp.runner.probe import run_probes

        await run_probes(step.expect.probe, environment, resolver, context, secret, result)
    if journey is not None:
        from qa_mcp.journey.run import finish

        await finish(journey, step, result, capture, context, secret, started)
    return result


def _base_url(environment: Environment, step: Step) -> str:
    if step.service:
        try:
            return environment.base_urls[step.service]
        except KeyError as exc:
            raise KeyError(f"service {step.service!r} has no base URL") from exc
    if len(environment.base_urls) == 1:
        return next(iter(environment.base_urls.values()))
    raise KeyError(f"step {step.name!r} needs a service when the environment has several base URLs")
