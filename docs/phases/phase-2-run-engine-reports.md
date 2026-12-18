# Phase 2 — Run engine and reports (week 4)

**Goal:** the MCP owns execution. The AI (or Jenkins) starts a run, gets a `run_id`, and the
engine runs many scenarios concurrently, stores the results and writes the reports.

**Done when:** 100 scenarios run concurrently through `start_run`, and Jenkins shows the JUnit results.

```bash
uv add aiosqlite "sqlalchemy[asyncio]" junit-xml typer
```


## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ done.** Code: `engine/runs.py`, `engine/suite.py`, `engine/queue.py`, `engine/redis_queue.py`, `store/db.py`, `reports/render.py`, `cli.py`.

Where the code differs: **the default queue is Redis Streams** (`QA_MCP_QUEUE=memory` for in-process). JUnit XSD isn't vendored. `sqlalchemy[asyncio]` (greenlet) is required. `Context` = `mcp.server.mcpserver.Context`.

- ✅ B3 fixed (`f194538`): `ids.py` + `paths.run_dir`. Verified: `write_report("../../pwn")` and `get_perf_summary("/etc/passwd")` → `invalid run_id`, and no files are created outside the reports root.
- ✅ H3 fixed (`070185d`): `qa-mcp-cli prune` keeps baselined, running and pending-patch runs, and rotates `audit.jsonl`.

---

## Step 2.1 — Results store

`src/qa_mcp/store/` (SQLAlchemy 2 async; SQLite now, Postgres in Phase 7 with the same code).

```sql
runs(id TEXT PK, suite TEXT, env TEXT, status TEXT,   -- queued|running|passed|failed|cancelled|error
     git_sha TEXT, started_at, finished_at, totals JSON, triggered_by TEXT)  -- ai|cli|jenkins
scenario_results(id PK, run_id FK, scenario TEXT, ok BOOL, duration_ms, worker TEXT, error TEXT)
step_results(id PK, scenario_result_id FK, idx INT, name, ok, status, elapsed_ms,
             trace_id, failures JSON, request JSON, response_excerpt TEXT)
artifacts(id PK, run_id FK, kind TEXT, path TEXT)     -- report files, logs, evidence
```

Big blobs (full logs, full responses) go to `reports/<run_id>/...` on disk, and only their paths go in the DB.

## Step 2.2 — Suites

A suite is a selection of scenarios:

```yaml
# suites/smoke.yaml
suite: smoke
include: { paths: ["scenarios/**/*.yaml"], tags: ["smoke"] }
exclude: { tags: ["slow"] }
concurrency: 20
timeout_per_scenario: 120s
```

`engine/suite.py` expands this into a list of scenario files, validated up front (fail
fast before anything runs).

## Step 2.3 — Queue abstraction and worker pool

```python
class JobQueue(Protocol):
    async def put(self, job: Job) -> None: ...
    async def get(self) -> Job: ...
    async def ack(self, job: Job) -> None: ...

class InProcessQueue(JobQueue): ...      # asyncio.Queue (QA_MCP_QUEUE=memory). Redis Streams is the default since Phase 7
```

`engine/worker.py`
- N worker coroutines (`concurrency` from the suite) take scenario jobs
- per-scenario `asyncio.timeout(...)`
- **per-service concurrency limits** (`asyncio.Semaphore` per base URL, from the environment config)
  so a suite can't overload one service by accident
- each finished scenario is written to the store right away (a crash loses at most in-flight work)

`engine/runs.py`
- `start(suite, env, triggered_by) -> run_id`: create the run row, expand the suite, put jobs in the
  queue, start a background task, **return immediately**
- `status(run_id)`: totals done / passed / failed / remaining, elapsed, ETA
- `cancel(run_id)`: set a cancel flag. Workers stop taking jobs for it, and in-flight scenarios
  are cancelled and their teardown still runs

## Step 2.4 — MCP tools + progress

```python
@mcp.tool()
async def start_run(suite: str, env: str, ctx: Context) -> dict:
    """Start a suite run. Returns run_id immediately; execution is handled by qa-mcp."""
    run_id = await engine.start(suite, env, triggered_by="ai")
    return {"run_id": run_id, "scenarios": n}

@mcp.tool()
async def run_status(run_id: str) -> dict: ...

@mcp.tool()
async def cancel_run(run_id: str) -> dict: ...
```

Progress: when a request includes a progress token, `run_status(run_id, wait_seconds=30)` can wait
and send `ctx.report_progress(done, total)` until something changes. The AI polls at most every
30s, and never has to receive the whole run inline.

Guard: `start_run` refuses an environment with `is_production: true` unless the suite has
`allow_production: true` **and** is read-only (Phase 7 hardens this).

## Step 2.5 — Reports

`src/qa_mcp/reports/`
- **JSON** (`reports/<run_id>/report.json`): full structured results
- **JUnit XML** (`report.junit.xml`): one testsuite per scenario file, one testcase per step.
  Failures include kind + detail. The trace ID goes in `system-out`
- **HTML** (`report.html`): a Jinja template with summary, failing scenarios first, and expandable steps

Expose as MCP **resources**:

```python
@mcp.resource("report://{run_id}/summary")
async def report_summary(run_id: str) -> str: ...    # short markdown summary
```

## Step 2.6 — CLI for Jenkins (no AI)

`src/qa_mcp/cli.py` with Typer:

```bash
qa-mcp-cli run --suite smoke --env staging --junit out/junit.xml --html out/report.html --fail-on-error
qa-mcp-cli status <run_id>
```

Add to `[project.scripts]`: `qa-mcp-cli = "qa_mcp.cli:app"`. Exit code is 0 when everything
passed, 1 on test failures, and 2 on engine errors.

Jenkins example:

```groovy
stage('QA') {
  steps { sh 'uv run qa-mcp-cli run --suite smoke --env staging --junit out/junit.xml --html out/report.html' }
  post  { always { junit 'out/junit.xml'; archiveArtifacts 'out/report.html' } }
}
```

---

## Testing

**Unit**
- suite expansion: include/exclude by tags and globs, and an invalid scenario fails before the run starts
- worker pool with fake scenarios (sleep + random pass/fail): concurrency limit respected
  (track the max simultaneous count), timeout marks the scenario as errored, cancel stops new work and teardown runs
- JUnit output validates against the JUnit XSD, and counts match
- store: results written incrementally (kill the engine midway, and the finished scenarios are still there)

**Integration**
- generate 100 copies of `ticket_purchase` with different `event_id`s, then `start_run(concurrency=20)`
  → all pass, and the run takes much less time than running them one after another
- `run_status` while running shows progress going up
- `cancel_run` midway → status `cancelled`, no stuck jobs

**Jenkins (or local equivalent):** run the CLI inside the `jenkins/jenkins` Docker image, or just
check the exit code + JUnit file locally.

## Confirm (checklist)

- [ ] In Claude: "start the smoke suite on local" → gets a run_id, then the summary when it's done
- [ ] 100 scenarios run concurrently with no errors, and the per-service limit is respected
- [ ] `report.html` opens and shows failures first
- [ ] The JUnit file is accepted by Jenkins (or a JUnit viewer)
- [ ] The CLI returns the right exit codes (0 / 1 / 2)
- [ ] The leak test is extended to the new tools and still passes
- [ ] Commit: `phase-2: run engine and reports`
