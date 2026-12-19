"""Docker stat samples and the bottleneck pick."""

from typing import Any


def cpu_percent(current: dict[str, Any], previous: dict[str, Any] | None) -> float | None:
    if previous is None:
        return None
    cpu_delta, system_delta, online = _deltas(current, previous)
    if system_delta <= 0 or cpu_delta < 0:
        return 0.0
    return (cpu_delta / system_delta) * online * 100.0


def sample_point(
    container: str,
    stats: dict[str, Any],
    previous: dict[str, Any] | None,
    *,
    quota_cores: float,
) -> dict[str, Any]:
    percent = cpu_percent(stats, previous)
    mem_used, mem_limit = _memory(stats)
    mem_percent = (mem_used / mem_limit) * 100.0 if mem_limit else 0.0
    cores = (percent or 0.0) / 100.0
    if quota_cores > 0:
        cpu_saturation = cores / quota_cores
    else:
        cpu_saturation = cores / _online(stats)
    throttled = _throttle_ratio(stats)
    saturation = max(cpu_saturation, mem_percent / 100.0, throttled)
    return {
        "container": container,
        "cpu_percent": round(percent or 0.0, 3),
        "mem_used": mem_used,
        "mem_limit": mem_limit,
        "mem_percent": round(mem_percent, 3),
        "net_rx": _net(stats, "rx_bytes"),
        "net_tx": _net(stats, "tx_bytes"),
        "saturation": round(saturation, 3),
        "quota_cores": quota_cores,
    }


def bottleneck(samples: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The container with the highest CPU or memory saturation, when it exceeds 85%."""
    best: dict[str, Any] | None = None
    for sample in samples:
        saturation = float(sample.get("saturation") or 0)
        if best is None or saturation > float(best.get("saturation") or 0):
            best = sample
    if best is None or float(best.get("saturation") or 0) < 0.85:
        return None
    return {
        "container": best.get("container"),
        "saturation": best.get("saturation"),
        "cpu_percent": best.get("cpu_percent"),
        "mem_percent": best.get("mem_percent"),
    }


def _deltas(current: dict[str, Any], previous: dict[str, Any]) -> tuple[float, float, int]:
    cpu = _usage(current)
    pre = _usage(previous)
    system = _system(current)
    pre_system = _system(previous)
    online = _online(current)
    return cpu - pre, system - pre_system, online


def _usage(stats: dict[str, Any]) -> float:
    cpu = stats.get("cpu_stats")
    if not isinstance(cpu, dict):
        return 0.0
    usage = cpu.get("cpu_usage")
    if not isinstance(usage, dict):
        return 0.0
    total = usage.get("total_usage")
    return float(total) if isinstance(total, (int, float)) else 0.0


def _system(stats: dict[str, Any]) -> float:
    cpu = stats.get("cpu_stats")
    if not isinstance(cpu, dict):
        return 0.0
    total = cpu.get("system_cpu_usage")
    return float(total) if isinstance(total, (int, float)) else 0.0


def _online(stats: dict[str, Any]) -> int:
    cpu = stats.get("cpu_stats")
    if not isinstance(cpu, dict):
        return 1
    online = cpu.get("online_cpus")
    if isinstance(online, int) and online > 0:
        return online
    usage = cpu.get("cpu_usage")
    if isinstance(usage, dict) and isinstance(usage.get("percpu_usage"), list):
        count = len(usage["percpu_usage"])
        return count or 1
    return 1


def _memory(stats: dict[str, Any]) -> tuple[float, float]:
    memory = stats.get("memory_stats")
    if not isinstance(memory, dict):
        return 0.0, 0.0
    used = memory.get("usage")
    limit = memory.get("limit")
    return (
        float(used) if isinstance(used, (int, float)) else 0.0,
        float(limit) if isinstance(limit, (int, float)) else 0.0,
    )


def _net(stats: dict[str, Any], field: str) -> int:
    networks = stats.get("networks")
    if not isinstance(networks, dict):
        return 0
    total = 0
    for item in networks.values():
        if isinstance(item, dict) and isinstance(item.get(field), int):
            total += int(item[field])
    return total


def _throttle_ratio(stats: dict[str, Any]) -> float:
    cpu = stats.get("cpu_stats")
    if not isinstance(cpu, dict):
        return 0.0
    throttling = cpu.get("throttling_data")
    if not isinstance(throttling, dict):
        return 0.0
    periods = throttling.get("periods")
    throttled = throttling.get("throttled_periods")
    if not isinstance(periods, int) or periods <= 0 or not isinstance(throttled, int):
        return 0.0
    return throttled / periods
