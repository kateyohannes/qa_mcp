"""Phase 5: k6 generation, summary parsing, CPU math, and the load guard."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from qa_mcp.config.load import load_scenario
from qa_mcp.config.models import Environment
from qa_mcp.perf.k6gen import render_script
from qa_mcp.perf.runner import load_load_test, refuse_load
from qa_mcp.perf.stats import bottleneck, cpu_percent, sample_point
from qa_mcp.perf.summary import is_regression, parse_summary

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.skipif(shutil.which("k6") is None, reason="k6 not installed")
def test_k6_inspect_accepts_the_purchase_script(tmp_path: Path) -> None:
    load = load_load_test(str(ROOT / "load" / "purchase_ramp.yaml"))
    scenario = load_scenario(load.scenario)
    scenario.steps[1].headers["X-Token"] = "Bearer {{ secret:api_pass }}"
    script = render_script(scenario, load)
    assert "S3cr3t-Leak-Probe" not in script
    assert "__ENV.SECRET_API_PASS" in script
    assert "__ENV.BASE_ORDER_SVC" in script
    assert "tags: { step: \"buy\" }" in script
    path = tmp_path / "script.js"
    path.write_text(script, encoding="utf-8")
    completed = subprocess.run(["k6", "inspect", str(path)], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_summary_parser_reads_percentiles() -> None:
    payload = json.loads((ROOT / "tests" / "fixtures" / "k6-summary.json").read_text())
    parsed = parse_summary(payload)
    buy = next(step for step in parsed["steps"] if step["step"] == "buy")
    assert buy["p50_ms"] == 30
    assert buy["p95_ms"] == 60
    assert buy["p99_ms"] == 75
    assert buy["rps"] == 4.5
    assert parsed["thresholds"][0]["ok"] is True


@pytest.mark.parametrize(
    ("ratio", "flagged"),
    [(1.10, False), (1.15, False), (1.16, True)],
)
def test_regression_tolerance(ratio: float, flagged: bool) -> None:
    assert is_regression(100 * ratio, 0, 100, 0, 0.15) is flagged


def test_a_few_milliseconds_on_a_fast_step_is_not_a_regression() -> None:
    assert is_regression(14.86, 0, 12.63, 0, 0.15) is False


def test_cpu_percent_and_bottleneck() -> None:
    previous = _stats(total=0, system=0)
    current = _stats(total=100, system=800, online=8)
    assert cpu_percent(current, previous) == 100
    quiet = sample_point("order-svc", current, previous, quota_cores=0)
    busy = {
        "container": "payment-svc",
        "saturation": 0.97,
        "cpu_percent": 20,
        "mem_percent": 10,
    }
    quiet_point = {**quiet, "saturation": 0.1}
    picked = bottleneck([quiet_point, busy])
    assert picked is not None
    assert picked["container"] == "payment-svc"
    assert bottleneck([quiet_point]) is None


def test_load_guard_refuses_local_and_production() -> None:
    local = Environment(name="local", base_urls={}, connections={}, allow_load=False)
    prod = Environment(
        name="prod", base_urls={}, connections={}, allow_load=True, is_production=True
    )
    with pytest.raises(PermissionError):
        refuse_load(local)
    with pytest.raises(PermissionError):
        refuse_load(prod)


def _stats(total: int, system: int, online: int = 1) -> dict[str, object]:
    return {
        "cpu_stats": {
            "online_cpus": online,
            "system_cpu_usage": system,
            "cpu_usage": {"total_usage": total, "percpu_usage": [0] * online},
            "throttling_data": {"periods": 10, "throttled_periods": 0},
        },
        "memory_stats": {"usage": 10, "limit": 1000},
        "networks": {"eth0": {"rx_bytes": 1, "tx_bytes": 2}},
    }
