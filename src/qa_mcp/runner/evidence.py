"""Grade explicit operation contracts independently of HTTP success."""

from qa_mcp.config.models import Environment, Step
from qa_mcp.runner.models import EffectReport, Failure, StepResult


def grade(step: Step, environment: Environment, result: StepResult) -> None:
    expect = step.expect
    required = set[str](expect.required_stages)
    if not required and not environment.strict_evidence:
        return
    required.add("api")
    if environment.strict_evidence:
        if result.request.method.upper() not in {"GET", "HEAD", "OPTIONS"}:
            required.add("final")
            if result.status is not None and 200 <= result.status < 300:
                required.add("database")
        if (
            expect.kafka
            or expect.nats
            or expect.rabbit
            or any(hop["kind"] in {"publish", "consume"} for hop in result.journey)
        ):
            required.update(("publish", "consume", "business", "final"))

    evidence: dict[str, list[str]] = {}

    def record(stage: str, report: EffectReport) -> None:
        status = "NOT_VERIFIED" if report.unavailable else "PASS" if report.met else "FAIL"
        evidence.setdefault(stage, []).append(status)

    if expect.status is not None and not step.observe_only and result.status is not None:
        api_failed = any(
            f.kind in {"status", "json", "extract", "schema", "latency", "error"}
            for f in result.failures
        )
        evidence["api"] = ["FAIL" if api_failed else "PASS"]

    for report in result.effects:
        if not report.stage:
            continue
        if (
            report.stage in {"database", "publish", "consume"}
            and report.matched
            and report.correlation != "trace"
        ):
            evidence.setdefault(report.stage, []).append("NOT_VERIFIED")
            continue
        if report.stage == "consume":
            record("publish", report.model_copy(update={"met": report.published}))
            if not report.published:
                continue
        record(report.stage, report)
    for hop in result.journey:
        stage = {"db": "database", "publish": "publish", "consume": "consume"}.get(str(hop["kind"]))
        if not stage or hop["status"] == "not_applicable":
            continue
        if stage == "consume" and "queue-level" in str(hop.get("matched")):
            evidence.setdefault(stage, []).append("NOT_VERIFIED")
            continue
        value = {"passed": "PASS", "failed": "FAIL", "timeout": "FAIL"}.get(
            str(hop["status"]), "NOT_VERIFIED"
        )
        evidence.setdefault(stage, []).append(value)
    for stage in sorted(required):
        values = evidence.get(stage, [])
        status = (
            "FAIL"
            if "FAIL" in values
            else "PASS"
            if values and all(value == "PASS" for value in values)
            else "NOT_VERIFIED"
        )
        result.stages[stage] = status
        if status == "NOT_VERIFIED" and not any(f.kind == "infra" for f in result.failures):
            result.failures.append(
                Failure(kind="unverified", detail=f"{stage}: required evidence missing")
            )
    result.ok = not result.failures and all(v == "PASS" for v in result.stages.values())
