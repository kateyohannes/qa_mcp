"""Run a generated k6 script, sample container stats, and record the summary."""

import asyncio
import gzip
import json
import os
from pathlib import Path
from typing import Any

import aiodocker
import yaml
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from qa_mcp.config.load import load_scenario
from qa_mcp.config.models import ConsumeSpec, Environment, RouteSpec, Scenario, ServiceMap
from qa_mcp.engine.suite import parse_duration
from qa_mcp.infra.docker import _find
from qa_mcp.paths import project_root, resolve_allowed, run_dir
from qa_mcp.perf.k6gen import render_script, secret_env_names, service_env
from qa_mcp.perf.models import LoadTest
from qa_mcp.perf.stats import bottleneck, sample_point
from qa_mcp.perf.summary import apply_baselines, parse_summary
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.store.db import Store


def read_perf(run_id: str) -> dict[str, Any]:
    path = run_dir(run_id) / "perf.json"
    if not path.is_file():
        return {"error": f"run {run_id} has no perf summary"}
    loaded = json.loads(path.read_text(encoding="utf-8"))
    return loaded if isinstance(loaded, dict) else {"error": "perf summary is not an object"}


def compare_saved(run_a: str, run_b: str) -> dict[str, Any]:
    from qa_mcp.perf.summary import compare_steps

    left = read_perf(run_a)
    right = read_perf(run_b)
    if "steps" in left and "steps" in right and "error" not in left and "error" not in right:
        a_steps = left["steps"] if isinstance(left["steps"], list) else []
        b_steps = right["steps"] if isinstance(right["steps"], list) else []
        return {
            "kind": "perf",
            "steps": compare_steps(
                [item for item in a_steps if isinstance(item, dict)],
                [item for item in b_steps if isinstance(item, dict)],
            ),
        }
    a_groups = _group_titles(run_a)
    b_groups = _group_titles(run_b)
    return {
        "kind": "functional",
        "new": sorted(b_groups - a_groups),
        "fixed": sorted(a_groups - b_groups),
        "still_failing": sorted(a_groups & b_groups),
    }


def _group_titles(run_id: str) -> set[str]:
    path = run_dir(run_id) / "groups.json"
    if not path.is_file():
        return set()
    loaded = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, list):
        return set()
    titles: set[str] = set()
    for item in loaded:
        if isinstance(item, dict) and item.get("title"):
            titles.add(str(item["title"]))
    return titles


def load_load_test(name: str) -> LoadTest:
    path = resolve_allowed(name, "load/{name}.yaml", "examples/load/{name}.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return LoadTest.model_validate(loaded)


def refuse_load(environment: Environment) -> None:
    from qa_mcp.policy import Action, require

    require(environment, Action.LOAD)


def max_runtime(load: LoadTest) -> float:
    profile = load.profile
    if profile.executor == "ramping-vus":
        return sum(parse_duration(stage.duration) for stage in profile.stages) + 30
    return parse_duration(profile.duration or "30s") + 30


async def execute_load(
    store: Store,
    run_id: str,
    load: LoadTest,
    environment: Environment,
) -> bool:
    directory = run_dir(run_id)
    directory.mkdir(parents=True, exist_ok=True)
    scenario = load_scenario(load.scenario)
    script = render_script(scenario, load)
    script_path = directory / "k6.js"
    script_path.write_text(script, encoding="utf-8")
    summary_path = directory / "k6-summary.json"
    points_path = directory / "k6-points.json"
    env = _k6_env(scenario, environment, load)
    samples: list[dict[str, Any]] = []
    proc = await asyncio.create_subprocess_exec(
        "k6",
        "run",
        "--summary-export",
        str(summary_path),
        "--out",
        f"json={points_path}",
        str(script_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        env=env,
    )
    stop = asyncio.Event()
    sampler = asyncio.create_task(_sample(environment, samples, stop), name=f"stats-{run_id}")
    try:
        await asyncio.wait_for(_stream(store, run_id, proc), timeout=max_runtime(load))
    except TimeoutError:
        proc.kill()
    finally:
        stop.set()
        await proc.wait()
        await sampler
    _gzip(points_path)
    parsed: dict[str, Any] = {"steps": [], "thresholds": []}
    if summary_path.is_file():
        loaded = json.loads(summary_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            parsed = parse_summary(loaded)
    baselines = await store.baselines(environment.name, load.load_test)
    raw_steps = parsed["steps"] if isinstance(parsed["steps"], list) else []
    step_rows = [item for item in raw_steps if isinstance(item, dict)]
    steps = apply_baselines(step_rows, baselines, load.tolerance)
    lag = await _lag(environment)
    drained: dict[str, Any] = {}
    if load.sanity > 0:
        drained = await drain(environment, parse_duration(load.sanity_drain))
    if drained and not drained["drained"]:
        sanity: dict[str, Any] = {
            "ok": False,
            "ran": 0,
            "reason": f"consumer lag did not drain within {load.sanity_drain}: "
            f"{drained['lag_after']}",
            "drain": drained,
        }
    else:
        sanity = await _sanity(load, environment)
        if drained:
            sanity["drain"] = drained
    picked = bottleneck(samples)
    summary = {
        "load_test": load.load_test,
        "env": environment.name,
        "steps": steps,
        "thresholds": parsed["thresholds"],
        "bottleneck": picked,
        "consumer_lag": lag,
        "sanity": sanity,
        "k6_exit": proc.returncode,
    }
    (directory / "perf.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (directory / "stats.json").write_text(json.dumps(samples), encoding="utf-8")
    ok = proc.returncode == 0 and bool(sanity.get("ok", True))
    await store.add_scenario(
        scenario_id=f"{run_id}:load",
        run_id=run_id,
        scenario=load.load_test,
        ok=ok,
        duration_ms=0,
        worker="k6",
        error=None if ok else "k6 thresholds failed or the post-load sample failed",
        steps=[
            {
                "name": str(step["step"]),
                "ok": not step.get("flagged"),
                "elapsed_ms": step.get("p95_ms") or 0,
                "failures": (
                    [{"kind": "latency", "detail": f"{step['step']} p95 regressed"}]
                    if step.get("flagged")
                    else []
                ),
                "effects": [],
                "request": {},
                "response_excerpt": "",
            }
            for step in steps
        ],
    )
    return ok


async def _stream(store: Store, run_id: str, proc: asyncio.subprocess.Process) -> None:
    if proc.stdout is None:
        await proc.wait()
        return
    while True:
        line = await proc.stdout.readline()
        if not line:
            break
        text = line.decode(errors="replace").strip()
        if text:
            await store.update_totals(run_id, progress=text[:200])
    await proc.wait()


async def _sample(
    environment: Environment, samples: list[dict[str, Any]], stop: asyncio.Event
) -> None:
    containers = _containers()
    previous: dict[str, dict[str, Any]] = {}
    quotas = await _quotas(containers)
    while not stop.is_set():
        docker = aiodocker.Docker()
        try:
            for name in containers:
                try:
                    found = await _find(docker, name)
                    if found is None:
                        continue
                    stats = await found.stats(stream=False)
                except Exception:
                    continue
                if isinstance(stats, list):
                    stats = stats[-1] if stats else None
                if not isinstance(stats, dict):
                    continue
                point = sample_point(
                    name,
                    stats,
                    previous.get(name),
                    quota_cores=quotas.get(name, 0.0),
                )
                previous[name] = stats
                if point["cpu_percent"] or point["saturation"]:
                    samples.append(point)
        finally:
            await docker.close()
        try:
            await asyncio.wait_for(stop.wait(), timeout=2)
        except TimeoutError:
            continue


def _containers() -> list[str]:
    path = project_root() / "examples" / "service-map.yaml"
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    services = loaded.get("services") if isinstance(loaded, dict) else None
    names: list[str] = []
    if isinstance(services, dict):
        for entry in services.values():
            if isinstance(entry, dict) and isinstance(entry.get("container"), str):
                names.append(entry["container"])
    return names


async def _quotas(containers: list[str]) -> dict[str, float]:
    found: dict[str, float] = {}
    docker = aiodocker.Docker()
    try:
        for name in containers:
            try:
                container = await _find(docker, name)
                if container is None:
                    continue
                info = await container.show()
            except Exception:
                continue
            found[name] = _quota(info if isinstance(info, dict) else {})
    finally:
        await docker.close()
    return found


def _quota(info: dict[str, Any]) -> float:
    host = info.get("HostConfig")
    if not isinstance(host, dict):
        return 0.0
    nano = host.get("NanoCpus")
    if isinstance(nano, int) and nano > 0:
        return nano / 1_000_000_000
    quota = host.get("CpuQuota")
    period = host.get("CpuPeriod")
    if isinstance(quota, int) and isinstance(period, int) and quota > 0 and period > 0:
        return quota / period
    return 0.0


def _k6_env(scenario: Scenario, environment: Environment, load: LoadTest) -> dict[str, str]:
    del load
    env = dict(os.environ)
    env["K6_SUMMARY_TREND_STATS"] = "avg,min,med,max,p(90),p(95),p(99)"
    for service, base in environment.base_urls.items():
        env[service_env(service)] = base.rstrip("/")
    resolver = SecretResolver()
    for name in secret_env_names(scenario):
        alias = name.removeprefix("SECRET_").lower()
        ref = environment.secrets.get(alias)
        if ref:
            env[name] = resolver.resolve(ref)
    return env


def _gzip(path: Path) -> None:
    if not path.is_file():
        return
    target = path.with_suffix(path.suffix + ".gz")
    with path.open("rb") as source, gzip.open(target, "wb") as dest:
        dest.write(source.read())
    path.unlink()


def flow_groups(service_map: ServiceMap | None) -> list[tuple[str, str]]:
    """(consumer group, topic) for every Kafka `on_consume` entry on the service map."""
    if service_map is None:
        return []
    brokers: dict[str, str] = {}
    for entry in service_map.services.values():
        specs: list[RouteSpec | ConsumeSpec] = [*entry.routes.values(), *entry.on_consume.values()]
        for spec in specs:
            for publish in spec.publishes:
                brokers.setdefault(publish.topic, publish.broker)
    pairs: list[tuple[str, str]] = []
    for entry in service_map.services.values():
        for topic, consume in entry.on_consume.items():
            if brokers.get(topic, "kafka") == "kafka":
                pairs.append((consume.group, topic))
    return sorted(set(pairs))


async def _lag(environment: Environment) -> dict[str, int | None]:
    kafka = next(
        (item.url for item in environment.connections.values() if item.kind == "kafka"),
        None,
    )
    pairs = flow_groups(_map_or_none(environment))
    if kafka is None or not pairs:
        return {}
    brokers = kafka.removeprefix("kafka://")
    found: dict[str, int | None] = {}
    for group, topic in pairs:
        key = group if len({g for g, _ in pairs if g == group}) == 1 else f"{group}:{topic}"
        try:
            found[key] = await _group_lag(brokers, group, topic)
        except Exception:
            found[key] = None
    return found


async def drain(
    environment: Environment, timeout_s: float, interval: float = 1.0
) -> dict[str, Any]:
    """Wait until every flow consumer group has caught up (lag 0) or the timeout passes."""
    loop = asyncio.get_running_loop()
    started = loop.time()
    before = await _lag(environment)
    lag = before
    while any(value for value in lag.values()) and loop.time() - started < timeout_s:
        await asyncio.sleep(interval)
        lag = await _lag(environment)
    return {
        "drained": not any(value for value in lag.values()),
        "waited_s": round(loop.time() - started, 1),
        "lag_before": before,
        "lag_after": lag,
    }


async def _group_lag(brokers: str, group: str, topic: str) -> int:
    admin = AIOKafkaAdminClient(bootstrap_servers=brokers)
    consumer = AIOKafkaConsumer(bootstrap_servers=brokers)
    await admin.start()
    await consumer.start()
    try:
        offsets = await admin.list_consumer_group_offsets(group)
        partitions = [tp for tp in offsets if tp.topic == topic]
        if not partitions:
            return 0
        ends = await consumer.end_offsets(partitions)
        lag = 0
        for tp, meta in offsets.items():
            if tp.topic != topic:
                continue
            end = ends.get(TopicPartition(tp.topic, tp.partition))
            if end is None:
                continue
            lag += max(0, int(end) - int(meta.offset))
        return lag
    finally:
        await consumer.stop()
        await admin.close()


async def _sanity(load: LoadTest, environment: Environment) -> dict[str, Any]:
    if load.sanity <= 0:
        return {"ok": True, "ran": 0}
    from qa_mcp.runner.scenario import execute_scenario
    from qa_mcp.spec.openapi import load_openapi

    for service, base in environment.base_urls.items():
        load_openapi(service, f"{base.rstrip('/')}/openapi.json")
    scenario = load_scenario(load.scenario)
    ids = [1000]
    if load.data.event_ids is not None and len(load.data.event_ids.range) == 2:
        # Past the load range, so the sample is not buying a seat the ramp sold.
        after = int(load.data.event_ids.range[1]) + 1
        ids = list(range(after, after + load.sanity))
    if load.sanity_journey:
        scenario = with_journeys(scenario, _map_or_none(environment))
    ok = True
    ran = 0
    results = []
    for event_id in ids[: load.sanity]:
        copy = scenario.model_copy(deep=True)
        copy.vars = {**copy.vars, "event_id": event_id}
        result = await execute_scenario(copy, environment, SecretResolver())
        results.append(result)
        ran += 1
        ok = ok and result.ok
    return {"ok": ok, "ran": ran, "journeys": journey_stats(results)}


def _map_or_none(environment: Environment) -> ServiceMap | None:
    from qa_mcp.journey.run import load_map

    try:
        return load_map(environment.service_map)
    except Exception:
        return None


def with_journeys(scenario: Scenario, service_map: ServiceMap | None) -> Scenario:
    """Turn on `journey: auto` for steps whose route is on the map (leave others alone)."""
    if service_map is None:
        return scenario
    from qa_mcp.journey.planner import match_route

    copy = scenario.model_copy(deep=True)
    for step in copy.steps:
        if step.journey != "off" or not step.service or step.protocol != "http":
            continue
        entry = service_map.services.get(step.service)
        if entry is not None and match_route(list(entry.routes), step.call):
            step.journey = "auto"
    return copy


def journey_stats(results: list[Any]) -> dict[str, dict[str, Any]]:
    """Per hop label: status counts and p95 hop latency across the post-load sample."""
    stats: dict[str, dict[str, Any]] = {}
    latencies: dict[str, list[float]] = {}
    for result in results:
        for step in result.steps:
            for hop in step.journey:
                label = str(hop.get("label"))
                entry = stats.setdefault(label, {"passed": 0, "failed": 0})
                status = str(hop.get("status"))
                bucket = "passed" if status in {"passed", "not_applicable"} else "failed"
                entry[bucket] += 1
                if status not in {"passed", "not_applicable"}:
                    entry.setdefault("statuses", {})
                    entry["statuses"][status] = entry["statuses"].get(status, 0) + 1
                latency = hop.get("hop_latency_ms")
                if isinstance(latency, (int, float)):
                    latencies.setdefault(label, []).append(float(latency))
    for label, values in latencies.items():
        ordered = sorted(values)
        stats[label]["p95_hop_ms"] = ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))]
    return stats
