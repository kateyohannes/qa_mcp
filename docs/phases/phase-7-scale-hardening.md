# Phase 7 — Scale and hardening (weeks 14–16)

**Goal:** run as a long-lived service with 1000+ scenarios across multiple workers, isolated
test data, flaky-test tracking, safety guards and self-monitoring.

**Done when:** 1000+ scenarios run across N workers, memory stays flat in a 24-hour soak test,
and the nightly Jenkins job runs on its own.

```bash
uv add uvloop orjson prometheus-client asyncpg
```


## Implementation status (revalidated at `71d6ff4`, 2026-12-17)

**Status: ⚠️ code done, operational checks open.** Code: `engine/redis_queue.py` (stream `qa:jobs`), `engine/worker.py`, `policy.py`, `approvals.py`, `isolation.py`, `analysis/flaky.py`, `ops/metrics.py`, `ops/soak.py`, `deploy/`.

Where the code differs: Redis Streams queue (not NATS). Ephemeral isolation returns a compose project name only (no Testcontainers). The integration test pushes 1,000 jobs through Redis Streams with 4 consumers.

- ✅ B5 fixed (`33d09e7`): one shared stream `qa:jobs`. The run is finalized once, from the store.
- ✅ B2 / B1 fixed: one policy module, and human approvals for gated tools.
- ⬜ **Human tasks:** 24h soak (`docs/evals/soak.png`), 3 unattended Jenkins nights, Claude Code deny rule for `qa-mcp-cli approve`, `v1.0.0` tag.
- ✅ `tests/integration/test_external_workers.py` starts two `qa-worker` processes, runs a 50-scenario suite, kills one worker, and checks the run finishes once with a report.
- ✅ H3: `qa-mcp-cli prune` keeps baselined and running reports and rotates `audit.jsonl`.

---

## Step 7.1 — Distributed queue

Implement `JobQueue` (Phase 2 interface) with **Redis Streams** (or NATS JetStream; pick one and record it in open decisions):

```
XADD qa:jobs * run_id <id> scenario <path> attempt 1
XREADGROUP GROUP qa-workers <worker-id> COUNT 1 BLOCK 5000 STREAMS qa:jobs >
XACK qa:jobs qa-workers <msg-id>
XAUTOCLAIM qa:jobs qa-workers <worker-id> 300000 0   # reclaim jobs from dead workers after 5 min
```

- **One stream for everyone:** the engine (embedded mode) and external `qa-worker`s both use `qa:jobs` / group `qa-workers`. Run completion is counted in the store, not with `queue.join()` (blocker B5)
- Idempotent: a reclaimed job checks the store first, and if the scenario result already exists it just acks
- Cancel: `SET qa:cancel:<run_id> 1`, which workers check between scenarios and between steps

## Step 7.2 — Split the processes

```
qa-mcp (MCP server)   → API only: start/status/analysis, no execution
qa-worker  × N        → asyncio loop, runs scenarios, owns watcher connections
qa-watchers (optional)→ shared long-lived watchers publishing events to Redis for workers to read
```

`qa-worker` entrypoint: `uv run qa-worker --concurrency 50`. Add a `Dockerfile` (python:3.12-slim + uv),
and a `deploy/docker-compose.yml` with `qa-mcp`, `qa-worker` (with `deploy.replicas`), Redis and Postgres.
Move the store to **Postgres** (same SQLAlchemy models, `asyncpg` driver).

## Step 7.3 — Performance tuning

- `uvloop.install()` in workers
- `orjson` for all JSON (responses, events, store payloads)
- confirm every schema validator is compiled once (cache hit-rate metric)
- shared `httpx.AsyncClient` per (env, service) with connection limits
- profile with `py-spy record -o profile.svg --pid <worker>` during a 1000-scenario run, and fix the top 3 hot spots

## Step 7.4 — Test data isolation

Choose per suite (`data_strategy` in the suite file):

| Strategy | How | Use when |
|---|---|---|
| `namespaced` | each run/worker gets a prefix: `vars.ns = "qa-{run_id[:6]}-{worker}"`, which scenarios use in IDs/emails; data pools hand out unique `event_id`s | shared staging |
| `pooled` | `data_pools.yaml` defines resources (accounts, events). A worker leases one with Redis `SET NX` + TTL and returns it after teardown | limited real fixtures |
| `ephemeral` | Testcontainers / a fresh compose project per run | full isolation, slower |

Teardown is required for `namespaced` and `pooled` suites (the validator rejects scenarios without it).
Add a nightly `cleanup(ns_prefix="qa-")` job for leftovers.

## Step 7.5 — Flakiness tracking

```sql
scenario_history(scenario TEXT, env TEXT, git_sha TEXT, run_id TEXT, ok BOOL, ts)
```

- A scenario is **flaky** if, over the last 20 runs, it both passed and failed **on the same git_sha**.
- Flaky scenarios get a label in reports and in `get_failure_groups` (`flaky: true, flip_rate`).
- Optional `retry_flaky: 1`. A pass on retry is recorded as `passed_on_retry` and is **not** hidden.
- The `analyze_run` prompt is updated: handle flaky groups separately from real defects.

## Step 7.6 — Safety hardening

- **Environment allowlist:** qa-mcp only loads environments from `environments/`. Tools can't take arbitrary URLs.
- **Production policy:** `is_production: true` → only suites marked `read_only: true` (GET-only steps, enforced by
  the runner) and never load tests.
- **DB users:** the watcher connections config must use read-only users. On startup, try a harmless write in a
  transaction that's rolled back; if it succeeds, warn (or refuse in strict mode).
- **Audit log:** every tool call → `audit(ts, tool, args_redacted, caller, result_status)`.
- **Rate limits:** max concurrent runs per env, max scenarios per run, max load duration.
- **Approval-gated tools:** `apply_map_patch`, `set_baseline`, `inject_failure` (Phase 8) need a **human approval record** (MCP elicitation or interactive `qa-mcp-cli approve`), never an `approved_by` argument the AI can fill in (blocker B1).
- **One policy module** (`policy.require(env, action)`) checked by every tool, the engine and workers (blocker B2).

## Step 7.7 — Self-observability

Prometheus metrics (`/metrics` on each process):
`qa_queue_depth`, `qa_jobs_inflight`, `qa_scenario_duration_seconds` (histogram),
`qa_watcher_lag_seconds{watcher}`, `qa_watcher_buffer_events{watcher}`, `process_resident_memory_bytes`,
`qa_tool_calls_total{tool,status}`.
Add a small Grafana dashboard JSON in `deploy/`.

## Step 7.8 — Jenkins nightly

```groovy
pipeline {
  triggers { cron('H 2 * * *') }
  stages {
    stage('Drift')  { steps { sh 'uv run qa-mcp-cli drift --env staging' } }
    stage('Regression') { steps { sh 'uv run qa-mcp-cli run --suite regression --env staging --junit out/junit.xml --html out/report.html' } }
  }
  post { always { junit 'out/junit.xml'; archiveArtifacts 'out/**' } }
}
```

The AI analysis is optional on top of this: the next morning, ask Claude to "analyze last night's regression run".

---

## Testing

- **Queue:** kill a worker mid-job → the job is reclaimed and finishes, with no duplicate result
- **Scale:** 1,000 scenarios, 4 workers × 50 concurrency → all done, and the throughput is recorded
- **Isolation:** 200 concurrent purchases using `namespaced` → zero data collisions (assert unique orders per ns)
- **Pool leasing:** 2 workers can never lease the same resource (property test)
- **Flaky detection:** fixture history with flips on one SHA → labeled flaky. Flips across different SHAs → not flaky
- **Safety:** a production env + a non-read-only suite → refused. A POST step in a read-only suite → refused at validation
- **Soak:** 24h of runs looping on the test bed. Memory (RSS) per worker must not grow more than 10%
  after warm-up, and watcher buffers stay within their limits

## Confirm (checklist)

- [ ] `docker compose -f deploy/docker-compose.yml up --scale qa-worker=4` runs a 1000+ scenario suite
- [ ] The worker-kill test passes (no lost or duplicated results)
- [ ] The soak test graph shows flat memory, saved to `docs/evals/soak.png`
- [ ] Flaky scenarios are labeled in reports and analysis
- [ ] Production guard tests pass. The audit log records every tool call
- [ ] The nightly Jenkins job runs 3 nights in a row without anyone touching it
- [ ] Commit + tag: `v1.0.0`
