"""Start, watch, and cancel suite runs. start() returns as soon as the jobs are queued."""

import asyncio
import contextlib
import json
import os
import socket
import subprocess
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

from qa_mcp.analysis.evidence import publish_run
from qa_mcp.config.load import load_environment, load_scenario
from qa_mcp.config.models import Environment, Scenario
from qa_mcp.engine.queue import InProcessQueue, Job, JobQueue, queue_for
from qa_mcp.engine.suite import SuiteSpec, expand_suite, load_suite, parse_duration
from qa_mcp.ids import validate_run_id
from qa_mcp.paths import run_dir
from qa_mcp.reports.render import summary_markdown, write_reports
from qa_mcp.runner.models import ScenarioResult
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.redact import REDACTOR
from qa_mcp.secrets.resolver import SecretResolver
from qa_mcp.spec.openapi import load_openapi
from qa_mcp.store.db import Store

log = structlog.get_logger("qa_mcp.engine")

# Which process drives a run: "<host>:<pid>:<boot>". A run whose owner is gone is aborted on
# the next start instead of staying "running" forever.
OWNER = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def owner_gone(owner: object) -> bool:
    """True when `owner` is a process on this host that no longer runs (or an earlier boot of
    this pid). Owners on other hosts are never judged."""
    if not isinstance(owner, str) or owner.count(":") < 2:
        return False
    host, pid_text, boot = owner.rsplit(":", 2)
    if host != socket.gethostname():
        return False
    try:
        pid = int(pid_text)
    except ValueError:
        return False
    if pid == os.getpid():
        return owner != OWNER
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


async def abort_runs(store: "Store", reason: str, *, only_owner: str | None = None) -> list[str]:
    """Finish unfinished runs as `error` with `reason`: those owned by `only_owner`, or (when
    None) those whose owner process is gone. Returns the run ids."""
    aborted: list[str] = []
    for run in await store.unfinished_runs():
        owner = (run.get("totals") or {}).get("owner")
        mine = only_owner is not None and owner == only_owner
        if not mine and (only_owner is not None or not owner_gone(owner)):
            continue
        await store.update_totals(run["id"], error=f"aborted: {reason}")
        if await store.claim_finish(run["id"], "error"):
            aborted.append(str(run["id"]))
            log.warning("run_aborted", run_id=run["id"], reason=reason, owner=owner)
    return aborted


Runner = Callable[[Scenario, Environment, SecretResolver], Awaitable[ScenarioResult]]


class Engine:
    def __init__(self, store: Store, runner: Runner = execute_scenario) -> None:
        self.store = store
        self.runner = runner
        self._cancel: set[str] = set()
        self._tasks: dict[str, set[asyncio.Task[Any]]] = defaultdict(set)
        self._drives: dict[str, asyncio.Task[None]] = {}
        self._queues: dict[str, JobQueue] = {}
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._ready = False

    def _admit(self) -> None:
        """Refuse a new run while QA_MCP_MAX_CONCURRENT_RUNS (default 20) are in progress."""
        limit = int(os.environ.get("QA_MCP_MAX_CONCURRENT_RUNS", "20"))
        active = sum(1 for task in self._drives.values() if not task.done())
        if limit > 0 and active >= limit:
            raise RuntimeError(
                f"{active} runs are in progress; the limit is {limit} "
                "(QA_MCP_MAX_CONCURRENT_RUNS). Wait for one to finish or cancel one."
            )

    async def start(self, suite_name: str, env_name: str, triggered_by: str) -> dict[str, Any]:
        await self._ensure()
        self._admit()
        spec, suite_path = load_suite(suite_name)
        paths = expand_suite(spec, suite_path)
        environment = load_environment(env_name)
        self._require_suite(paths, environment)
        limit = int(os.environ.get("QA_MCP_MAX_SCENARIOS", "5000"))
        if len(paths) > limit:
            raise ValueError(f"suite has {len(paths)} scenarios; the limit is {limit}")
        warnings = await self._drift_warnings(env_name, environment)
        if self.runner is execute_scenario:
            for service, base in environment.base_urls.items():
                load_openapi(service, f"{base.rstrip('/')}/openapi.json")
        run_id = uuid.uuid4().hex
        await self.store.create_run(
            run_id,
            suite=str(suite_path),
            env=env_name,
            total=len(paths),
            triggered_by=triggered_by,
            git_sha=_git_sha(environment, suite_path),
            owner=OWNER,
        )
        execution = await _prepare_execution(warnings)
        queue = queue_for(run_id)
        for index, path in enumerate(paths):
            await queue.put(Job(run_id=run_id, scenario_path=str(path), index=index))
        self._queues[run_id] = queue
        self._drives[run_id] = asyncio.create_task(
            self._drive(run_id, spec, environment, queue), name=f"run-{run_id}"
        )
        if warnings:
            await self.store.update_totals(run_id, warnings=warnings)
        from qa_mcp.engine.queue import queue_mode

        log.info(
            "run_started",
            run_id=run_id,
            suite=str(suite_path),
            env=env_name,
            scenarios=len(paths),
            queue=queue_mode(),
            triggered_by=triggered_by,
        )

        return {
            "run_id": run_id,
            "scenarios": len(paths),
            "queue": queue_mode(),
            "execution": execution,
            "warnings": warnings,
        }

    async def start_load(self, load_name: str, env_name: str, triggered_by: str) -> dict[str, Any]:
        await self._ensure()
        self._admit()
        from qa_mcp.perf.runner import load_load_test

        environment = load_environment(env_name)
        from qa_mcp.policy import Action, require

        require(environment, Action.LOAD)
        load = load_load_test(load_name)
        from qa_mcp.perf.runner import max_runtime

        cap = float(os.environ.get("QA_MCP_MAX_LOAD_SECONDS", "3600"))
        if max_runtime(load) > cap:
            raise PermissionError(f"load test exceeds the {cap:g}s limit")
        run_id = uuid.uuid4().hex
        await self.store.create_run(
            run_id,
            suite=load.load_test,
            env=env_name,
            total=1,
            triggered_by=triggered_by,
            git_sha=_git_sha(environment, _scenario_file(load.scenario)),
            owner=OWNER,
        )
        self._drives[run_id] = asyncio.create_task(
            self._drive_load(run_id, load, environment), name=f"load-{run_id}"
        )
        return {"run_id": run_id}

    async def set_baseline(
        self, run_id: str, ctx: Any | None = None, approval_id: str | None = None
    ) -> dict[str, Any]:
        validate_run_id(run_id)
        from qa_mcp.approvals import gate

        decision = await gate("set_baseline", run_id, ctx, approval_id)
        if isinstance(decision, dict):
            return decision
        await self._ensure()
        path = run_dir(run_id) / "perf.json"
        summary = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(summary, dict):
            raise ValueError(f"run {run_id} has no perf summary")
        steps = summary.get("steps")
        if not isinstance(steps, list):
            raise ValueError(f"run {run_id} has no perf steps")
        saved = 0
        for step in steps:
            if not isinstance(step, dict):
                continue
            await self.store.upsert_baseline(
                env=str(summary.get("env") or ""),
                load_test=str(summary.get("load_test") or ""),
                step=str(step.get("step") or ""),
                p95_ms=float(step.get("p95_ms") or 0),
                rps=float(step.get("rps") or 0),
                error_rate=float(step.get("error_rate") or 0),
                run_id=run_id,
            )
            saved += 1
        return {"run_id": run_id, "steps": saved}

    async def _drive_load(self, run_id: str, load: object, environment: Environment) -> None:
        from qa_mcp.perf.models import LoadTest
        from qa_mcp.perf.runner import execute_load

        if not isinstance(load, LoadTest):
            await self.store.set_status(run_id, "error", finished=True)
            await self._notify(run_id, "error")
            return
        await self.store.set_status(run_id, "running")
        try:
            ok = await execute_load(self.store, run_id, load, environment)
        except Exception as exc:
            log.error("load_failed", run_id=run_id, error=str(exc)[:500])
            await self.store.update_totals(run_id, error=str(exc)[:500])
            await self.store.set_status(run_id, "error", finished=True)
            await self._notify(run_id, "error")
            return
        final = "passed" if ok else "failed"
        log.info("load_finished", run_id=run_id, status=final)
        await self.store.set_status(run_id, final, finished=True)
        await self._notify(run_id, final)

    async def wait(self, run_id: str) -> None:
        validate_run_id(run_id)
        drive = self._drives.get(run_id)
        if drive is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await drive

    async def status(
        self,
        run_id: str,
        wait_seconds: float = 0,
        on_progress: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        validate_run_id(run_id)
        await self._ensure()
        snapshot = await self._snapshot(run_id)
        if on_progress is not None:
            await on_progress(snapshot)
        if wait_seconds <= 0:
            return snapshot
        deadline = asyncio.get_running_loop().time() + wait_seconds
        seen = snapshot["done"]
        while asyncio.get_running_loop().time() < deadline:
            if snapshot["status"] not in {"queued", "running"} or snapshot["done"] != seen:
                break
            await asyncio.sleep(0.05)
            snapshot = await self._snapshot(run_id)
            if on_progress is not None:
                await on_progress(snapshot)
        return snapshot

    async def wait_until_done(
        self,
        run_id: str,
        timeout_seconds: float,
        on_progress: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
        heartbeat_seconds: float = 5.0,
    ) -> dict[str, Any]:
        """Wait until the run leaves queued/running or the timeout passes. Progress is reported
        on every change and at least every `heartbeat_seconds`."""
        validate_run_id(run_id)
        await self._ensure()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout_seconds)
        snapshot = await self._snapshot(run_id)
        last_done, last_beat = -1, 0.0
        while True:
            now = loop.time()
            if on_progress is not None and (
                snapshot["done"] != last_done or now - last_beat >= heartbeat_seconds
            ):
                await on_progress(snapshot)
                last_done, last_beat = snapshot["done"], now
            finished = snapshot["status"] not in {"queued", "running"}
            if finished or now >= deadline:
                return {**snapshot, "finished": finished}
            await asyncio.sleep(min(0.25, max(0.0, deadline - now)))
            snapshot = await self._snapshot(run_id)

    async def cancel(self, run_id: str) -> dict[str, Any]:
        validate_run_id(run_id)
        await self._ensure()
        self._cancel.add(run_id)
        queue = self._queues.get(run_id)
        if queue is not None and hasattr(queue, "cancel"):
            await queue.cancel(run_id)
        for task in list(self._tasks.get(run_id, ())):
            task.cancel()
        await self.store.set_status(run_id, "cancelled")
        return {"run_id": run_id, "status": "cancelled"}

    async def report_payload(self, run_id: str) -> dict[str, Any]:
        validate_run_id(run_id)
        await self._ensure()
        run = await self.store.get_run(run_id)
        pairs = await self._pairs(run_id)
        from qa_mcp.reports.render import build_payload

        return build_payload(run, pairs)

    async def summary(self, run_id: str) -> str:
        payload = await self.report_payload(run_id)
        return summary_markdown(payload)

    async def _drive(
        self,
        run_id: str,
        spec: SuiteSpec,
        environment: Environment,
        queue: JobQueue,
    ) -> None:
        await self.store.set_status(run_id, "running")
        external = _external_workers()
        workers = []
        if not external:
            workers = [
                asyncio.create_task(self._worker(run_id, environment, spec, queue, index))
                for index in range(max(1, spec.concurrency))
            ]
        try:
            if external or not isinstance(queue, InProcessQueue):
                await self._wait_done(run_id)
            else:
                await queue.join()
        except Exception:
            await self.store.set_status(run_id, "error", finished=True)
            await self._notify(run_id, "error")
            raise
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            await queue.close()
        await self._finalize(run_id)

    async def _wait_done(self, run_id: str) -> None:
        while True:
            run = await self.store.get_run(run_id)
            total = int((run.get("totals") or {}).get("total") or 0)
            done = len(await self.store.scenarios(run_id))
            if total and done >= total:
                return
            await asyncio.sleep(0.05)

    async def _finalize(self, run_id: str) -> None:
        run = await self.store.get_run(run_id)
        rows = await self.store.scenarios(run_id)
        failing = [row for row in rows if not row["ok"]]
        failed = len(failing)
        if run_id in self._cancel or run["status"] == "cancelled":
            final = "cancelled"
        elif failed and all(
            is_infra(row.get("error")) or str(row.get("error")).startswith("unverified:")
            for row in failing
        ):
            # Nothing was shown to be wrong; the environment could not be checked.
            final = "error"
        elif failed:
            final = "failed"
        else:
            final = "passed"
        if not await self.store.claim_finish(run_id, final):
            return
        log.info("run_finished", run_id=run_id, status=final, scenarios=len(rows), failed=failed)
        await self._write_reports(run_id)
        await self._notify(run_id, final)

    async def _stopped(self, run_id: str) -> bool:
        if run_id in self._cancel:
            return True
        from qa_mcp.engine.queue import queue_mode

        if queue_mode() == "memory":
            return False
        from qa_mcp.engine.redis_queue import RedisQueue

        queue = RedisQueue(block_ms=200)
        try:
            return await queue.cancelled(run_id)
        finally:
            await queue.close()

    async def _worker(
        self,
        run_id: str,
        environment: Environment,
        spec: SuiteSpec,
        queue: JobQueue,
        index: int,
    ) -> None:
        timeout = parse_duration(spec.timeout_per_scenario)
        while True:
            try:
                job = await queue.get(consumer=f"worker-{index}")
            except TimeoutError:
                continue
            try:
                if job.run_id != run_id:
                    await self.run_queued(job)
                    continue
                if await self._stopped(job.run_id):
                    await self._store_outcome(
                        job, worker=f"worker-{index}", ok=False, error="cancelled", steps=[]
                    )
                    continue
                await self._run_job(job, environment, timeout, f"worker-{index}", spec)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await self._store_outcome(
                    job, worker=f"worker-{index}", ok=False, error=str(exc), steps=[]
                )
            finally:
                await queue.ack(job)

    async def run_queued(self, job: Job) -> None:
        """Run one job that a Redis worker claimed."""
        await self._ensure()
        run = await self.store.get_run(job.run_id)
        environment = load_environment(str(run["env"]))
        spec, _path = load_suite(str(run["suite"]))
        if await self._stopped(job.run_id):
            await self._store_outcome(
                job, worker="redis-worker", ok=False, error="cancelled", steps=[]
            )
            return
        await self._run_job(
            job, environment, parse_duration(spec.timeout_per_scenario), "redis-worker", spec
        )

    async def _run_job(
        self,
        job: Job,
        environment: Environment,
        limit_s: float,
        worker: str,
        spec: SuiteSpec | None = None,
    ) -> None:
        scenario = load_scenario(job.scenario_path)
        from qa_mcp.policy import Action, require, scenario_action

        require(environment, scenario_action(scenario))
        if scenario.chaos is not None:
            require(environment, Action.CHAOS)
        if spec is not None and spec.data_strategy == "namespaced":
            from qa_mcp.isolation import namespace

            scenario = scenario.model_copy(deep=True)
            scenario.vars = {**scenario.vars, "ns": namespace(job.run_id, worker)}
        task: asyncio.Task[Any] = asyncio.create_task(
            self._limited(scenario, environment, job.run_id), name=f"scenario-{job.index}"
        )
        self._tasks[job.run_id].add(task)
        try:
            async with asyncio.timeout(limit_s):
                result = await task
        except TimeoutError:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            await self._store_outcome(job, worker=worker, ok=False, error="timeout", steps=[])
            return
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                raise
            await self._store_outcome(job, worker=worker, ok=False, error="cancelled", steps=[])
            return
        finally:
            self._tasks[job.run_id].discard(task)
        retried_ok = False
        if spec is not None and spec.retry_flaky and not result.ok:
            retry = await self.runner(scenario, environment, SecretResolver())
            if retry.ok:
                result = retry
                retried_ok = True
        dumped = REDACTOR.scrub(result.model_dump(mode="json"))
        steps = dumped["steps"] if isinstance(dumped, dict) else []
        if retried_ok:
            error: str | None = "passed_on_retry"
        elif result.ok:
            error = None
        else:
            error = str(_first_error(steps) or "failed")
        await self._store_outcome(
            job,
            worker=worker,
            ok=bool(result.ok),
            error=error,
            steps=steps if isinstance(steps, list) else [],
            duration_ms=result.duration_ms,
        )

    async def _limited(
        self, scenario: Scenario, environment: Environment, run_id: str
    ) -> ScenarioResult:
        names = sorted(
            {
                step.service
                for step in [*scenario.steps, *scenario.teardown]
                if step.service and step.service in environment.concurrency_per_service
            }
        )
        semaphores = [
            self._semaphore(name, environment.concurrency_per_service[name]) for name in names
        ]
        for semaphore in semaphores:
            await semaphore.acquire()
        try:
            if self.runner is execute_scenario:
                return await execute_scenario(
                    scenario,
                    environment,
                    SecretResolver(),
                    stop=lambda: self._stopped(run_id),
                )
            return await self.runner(scenario, environment, SecretResolver())
        finally:
            for semaphore in reversed(semaphores):
                semaphore.release()

    def _semaphore(self, name: str, limit: int) -> asyncio.Semaphore:
        semaphore = self._semaphores.get(name)
        if semaphore is None:
            semaphore = asyncio.Semaphore(limit)
            self._semaphores[name] = semaphore
        return semaphore

    async def _store_outcome(
        self,
        job: Job,
        *,
        worker: str,
        ok: bool,
        error: str | None,
        steps: list[Any],
        duration_ms: float = 0,
    ) -> None:
        scenario_id = f"{job.run_id}:{job.index}"
        if await self.store.has_scenario(scenario_id):
            return
        scenario_name = Path(job.scenario_path).stem
        try:
            scenario_name = load_scenario(job.scenario_path).scenario
        except Exception as exc:  # the row is still stored under the file name
            log.debug("scenario_name_unreadable", path=job.scenario_path, error=str(exc))
        outcome = "passed" if ok else ("infra" if is_infra(error) else "failed")
        (log.info if ok else log.warning)(
            "scenario_finished",
            run_id=job.run_id,
            scenario=scenario_name,
            index=job.index,
            outcome=outcome,
            worker=worker,
            duration_ms=duration_ms,
            error=(error or "")[:300] or None,
        )
        await self.store.add_scenario(
            scenario_id=scenario_id,
            run_id=job.run_id,
            scenario=scenario_name,
            ok=ok,
            duration_ms=duration_ms,
            worker=worker,
            error=error,
            steps=steps,
        )

    async def _snapshot(self, run_id: str) -> dict[str, Any]:
        run = await self.store.get_run(run_id)
        rows = await self.store.scenarios(run_id)
        total = int((run["totals"] or {}).get("total") or 0)
        done = len(rows)
        passed = sum(1 for row in rows if row["ok"])
        failed = done - passed
        started = run["started_at"]
        elapsed = 0.0
        if isinstance(started, datetime):
            elapsed = (datetime.now(UTC) - started).total_seconds()
        eta = None
        if done and total > done:
            eta = round(elapsed / done * (total - done), 3)
        progress = (run["totals"] or {}).get("progress")
        snapshot = {
            "run_id": run_id,
            "status": run["status"],
            "total": total,
            "done": done,
            "passed": passed,
            "failed": failed,
            "infra": sum(1 for row in rows if not row["ok"] and is_infra(row.get("error"))),
            "remaining": max(0, total - done),
            "elapsed_s": round(elapsed, 3),
            "eta_s": eta,
        }
        if isinstance(progress, str) and progress:
            snapshot["progress"] = progress
        return snapshot

    async def _pairs(self, run_id: str) -> list[tuple[dict[str, Any], list[dict[str, Any]]]]:
        rows = await self.store.scenarios(run_id)
        pairs: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
        for row in rows:
            pairs.append((row, await self.store.steps_for(row["id"])))
        return pairs

    async def _notify(self, run_id: str, status: str) -> None:
        try:
            from qa_mcp.ext.notify import notify_run

            await notify_run(run_id, status, f"reports/{run_id}/report.md")
        except Exception:
            return

    async def _write_reports(self, run_id: str) -> None:
        run = await self.store.get_run(run_id)
        pairs = await self._pairs(run_id)
        directory = run_dir(run_id)
        written = write_reports(directory, run, pairs)
        await publish_run(directory, run, pairs)
        for kind, path in written.items():
            await self.store.add_artifact(f"{run_id}:{kind}", run_id, kind, str(path))

    async def _ensure(self) -> None:
        if not self._ready:
            await self.store.init()
            self._ready = True
            try:
                await abort_runs(self.store, "the qa-mcp process that drove this run stopped")
            except Exception as exc:  # recovery must never block new runs
                log.warning("orphan_recovery_failed", error=str(exc)[:300])

    async def _drift_warnings(self, env_name: str, environment: Environment) -> list[str]:
        if self.runner is not execute_scenario:
            return []
        from qa_mcp.gitwatch.drift import check_drift

        try:
            drift = await check_drift(env_name)
        except Exception as exc:
            warnings = [f"drift check failed: {exc}"]
        else:
            found = drift.get("mismatches")
            warnings = []
            if isinstance(found, list):
                for item in found:
                    if isinstance(item, dict):
                        warnings.append(
                            f"{item.get('kind')} {item.get('name')}: {item.get('detail')}"
                        )
        if environment.strict_drift and warnings:
            raise RuntimeError("drift: " + "; ".join(warnings[:5]))
        return warnings[:20]

    @staticmethod
    def _require_suite(paths: list[Path], environment: Environment) -> None:
        from qa_mcp.policy import Action, require, scenario_action

        for path in paths:
            scenario = load_scenario(str(path))
            require(environment, scenario_action(scenario))
            if scenario.chaos is not None:
                require(environment, Action.CHAOS)


def _external_workers() -> bool:
    """Jobs run in other processes: `external` workers, or ones this server `spawn`ed."""
    from qa_mcp.engine.queue import queue_mode

    mode = os.environ.get("QA_MCP_EXECUTION", "embedded")
    return mode in {"external", "spawn"} and queue_mode() != "memory"


async def _prepare_execution(warnings: list[str]) -> str:
    """Where jobs will run: `in-process`, `external workers`, or `spawned workers (n)`."""
    from qa_mcp.engine.queue import queue_mode

    mode = os.environ.get("QA_MCP_EXECUTION", "embedded")
    if mode == "spawn":
        if queue_mode() == "memory":
            warnings.append("QA_MCP_EXECUTION=spawn needs Redis; running in-process instead")
            return "in-process"
        from qa_mcp.engine.spawn import POOL, spawn_settings

        count, concurrency = spawn_settings()
        await POOL.ensure(count, concurrency)
        return f"spawned workers ({POOL.alive()})"
    return "external workers" if _external_workers() else "in-process"


def _first_error(steps: object) -> str | None:
    """Prefer a demonstrated defect to unavailable or incomplete evidence."""
    if not isinstance(steps, list):
        return None
    first_infra: str | None = None
    unverified: str | None = None
    for step in steps:
        if not isinstance(step, dict) or step.get("ok"):
            continue
        failures = step.get("failures") or []
        if not isinstance(failures, list):
            continue
        for item in failures:
            if not isinstance(item, dict):
                continue
            text = f"{item.get('kind')}: {item.get('detail')}"
            if item.get("kind") == "unverified":
                unverified = unverified or text
                continue
            if item.get("kind") != "infra":
                return text
            first_infra = first_infra or text
    return first_infra or unverified


def is_infra(error: object) -> bool:
    """A scenario row whose failures were all infrastructure (see runner/infra.py)."""
    return isinstance(error, str) and error.startswith("infra:")


def _git_sha(environment: Environment, tested: Path | None) -> str | None:
    """Commit of the code under test, not of qa-mcp: the environment's `git_repo`, else the
    repository holding the suite or scenario (your QA folder lives in your project's repo).
    None when neither is in a git repository."""
    if environment.git_repo:
        directory = Path(environment.git_repo).expanduser()
    elif tested is not None:
        directory = tested.parent
    else:
        return None
    if not directory.is_dir():
        return None
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=directory,
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout.strip() or None


def _scenario_file(name: str) -> Path | None:
    from qa_mcp.paths import resolve_allowed

    try:
        return resolve_allowed(name, "scenarios/{name}.yaml", "examples/scenarios/{name}.yaml")
    except (OSError, ValueError):
        return None


_engine: Engine | None = None


def get_engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = Engine(Store())
    return _engine
