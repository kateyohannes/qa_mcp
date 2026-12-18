"""Parse a k6 summary export and compare it with a baseline."""

from typing import Any

_NOISE_MS = 10.0  # a smaller p95 rise is percentile noise, not a regression


def is_regression(
    p95_ms: float,
    error_rate: float,
    baseline_p95_ms: float,
    baseline_error_rate: float,
    tolerance: float = 0.15,
) -> bool:
    rise = p95_ms - baseline_p95_ms
    if baseline_p95_ms and rise > _NOISE_MS and p95_ms > baseline_p95_ms * (1 + tolerance):
        return True
    return error_rate > baseline_error_rate + 0.005


def parse_summary(payload: dict[str, Any]) -> dict[str, Any]:
    metrics = payload.get("metrics")
    if not isinstance(metrics, dict):
        return {"steps": [], "thresholds": []}
    steps: list[dict[str, Any]] = []
    thresholds: list[dict[str, Any]] = []
    names = _step_names(metrics)
    for name in names:
        duration = _metric(metrics, f"http_req_duration{{step:{name}}}")
        reqs = _metric(metrics, f"http_reqs{{step:{name}}}")
        failed = _metric(metrics, f"http_req_failed{{step:{name}}}")
        values = _values(duration)
        steps.append(
            {
                "step": name,
                "p50_ms": _num(values, "med"),
                "p90_ms": _num(values, "p(90)"),
                "p95_ms": _num(values, "p(95)"),
                "p99_ms": _num(values, "p(99)"),
                "rps": _num(_values(reqs), "rate"),
                "error_rate": _num(_values(failed), "value"),
            }
        )
        thresholds.extend(_thresholds(duration, f"http_req_duration{{step:{name}}}"))
        thresholds.extend(_thresholds(failed, f"http_req_failed{{step:{name}}}"))
    return {"steps": steps, "thresholds": thresholds}


KNOCK_ON_RATIO = 0.5  # a co-moving step whose rise is under half the main rise


def apply_baselines(
    steps: list[dict[str, Any]],
    baselines: dict[str, dict[str, float]],
    tolerance: float,
) -> list[dict[str, Any]]:
    """Flag regressions against the baselines, then attribute latency regressions.

    Steps of one k6 iteration share virtual users, so a slow step drags the others' p95 up a
    little. When several steps regress on latency only, the one with the largest rise is the
    primary; another whose rise is under KNOCK_ON_RATIO of it is reported as `knock_on_of`
    that step and not flagged. Error-rate regressions are always flagged.
    """
    found: list[dict[str, Any]] = []
    for step in steps:
        name = str(step.get("step") or "")
        baseline = baselines.get(name)
        if baseline is None:
            found.append({**step, "flagged": False})
            continue
        p95 = float(step.get("p95_ms") or 0)
        errors = float(step.get("error_rate") or 0)
        latency = is_regression(p95, 0.0, baseline["p95_ms"], 1.0, tolerance)
        error = errors > baseline["error_rate"] + 0.005
        found.append(
            {
                **step,
                "flagged": latency or error,
                "regression": "+".join(
                    kind for kind, hit in (("latency", latency), ("errors", error)) if hit
                ),
                "rise_ms": round(p95 - baseline["p95_ms"], 3),
                "baseline_p95_ms": baseline["p95_ms"],
                "baseline_error_rate": baseline["error_rate"],
            }
        )
    latency_only = [s for s in found if s.get("regression") == "latency"]
    if len(latency_only) > 1:
        primary = max(latency_only, key=lambda s: float(s["rise_ms"]))
        for step in latency_only:
            if step is primary:
                continue
            if float(step["rise_ms"]) < KNOCK_ON_RATIO * float(primary["rise_ms"]):
                step["flagged"] = False
                step["knock_on_of"] = primary["step"]
    return found


def compare_steps(left: list[dict[str, Any]], right: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_left = {str(item.get("step")): item for item in left}
    by_right = {str(item.get("step")): item for item in right}
    rows: list[dict[str, Any]] = []
    for name in sorted(set(by_left) | set(by_right)):
        a = by_left.get(name) or {}
        b = by_right.get(name) or {}
        rows.append(
            {
                "step": name,
                "p95_ms_a": a.get("p95_ms"),
                "p95_ms_b": b.get("p95_ms"),
                "delta_p95_ms": _delta(a.get("p95_ms"), b.get("p95_ms")),
            }
        )
    return rows


def _step_names(metrics: dict[str, Any]) -> list[str]:
    names: list[str] = []
    prefix = "http_req_duration{step:"
    for key in metrics:
        if key.startswith(prefix) and key.endswith("}"):
            names.append(key[len(prefix) : -1])
    return sorted(names)


def _metric(metrics: dict[str, Any], key: str) -> dict[str, Any]:
    value = metrics.get(key)
    return value if isinstance(value, dict) else {}


def _values(metric: dict[str, Any]) -> dict[str, Any]:
    nested = metric.get("values")
    if isinstance(nested, dict):
        return nested
    return metric


def _num(values: dict[str, Any], key: str) -> float:
    raw = values.get(key)
    if isinstance(raw, (int, float)):
        return float(raw)
    return 0.0


def _thresholds(metric: dict[str, Any], name: str) -> list[dict[str, Any]]:
    raw = metric.get("thresholds")
    if not isinstance(raw, dict):
        return []
    rows: list[dict[str, Any]] = []
    for label, status in raw.items():
        rows.append({"metric": name, "threshold": str(label), "ok": _ok(status)})
    return rows


def _ok(status: object) -> bool:
    if isinstance(status, dict):
        return bool(status.get("ok"))
    if isinstance(status, bool):
        # k6 2.2 stores true when the threshold was crossed.
        return not status
    return False


def _delta(left: object, right: object) -> float | None:
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return round(float(right) - float(left), 3)
    return None
