# 14 — Production readiness (audit 2026-12-18)

Goal: qa-mcp runs for days against a large system (31 services, >1000 scenarios) and every
`failed` it reports is a real defect in the system under test. The integration run of
2026-12-18 showed the main risk: **the MCP reported failures that were its own fault**
(Kafka watcher dropped topics; sanity sampled during backlog). This list closes the places
where that can still happen, then makes the server operable.

Rule for every item: a problem in qa-mcp or the environment must surface as an
**infrastructure error**, never as a failed expectation.

## P0 — false results (trust)

| # | Limitation found in the code | Effect | Fix |
|---|---|---|---|
| 1 | Watcher background tasks (`kafka`, `cdc`, `mongo`, `redis`, `oracle`) are started once with `create_task` and never supervised. No reconnect, no backoff. The hub keeps handing out the dead watcher. | One broker or DB blip → every later run says "not published / no mutation" until qa-mcp restarts. | Shared supervisor: restart with backoff, keep `state` (`running`/`reconnecting`/`down`), `last_error`, and the gap (time span with no coverage). Collect over a gap → infra error. |
| 2 | `Ring` is a `deque(maxlen=10_000)`; overflow drops the oldest events silently. | Under load or on a busy system, an expected event is evicted before collect → false "not found". | Count drops; if a cursor is older than the oldest kept event, report `infra: window overflowed (N events dropped)`. `QA_MCP_RING_SIZE` env. |
| 3 | Errors are swallowed into "empty": Kafka committed offsets → `{}` (reads as *not consumed*), NATS `get_msg` → `continue`, CDC topic refresh → `pass`. | Broker/admin errors look like a consumer bug. | Return *unknown* with the reason; the expectation becomes an infra error, not a failure. |
| 4 | `Failure.kind` has no infrastructure category; a run is `passed` or `failed`. | The analysis agent and JUnit cannot tell "service bug" from "test environment broke". | New `Failure.kind = "infra"`; run status `error` when only infra failures occurred; JUnit `<error>` instead of `<failure>`; `analyze_run` prompt treats it separately. |
| 5 | `analysis/evidence.py::_entity` hard-codes demo names (`order.created`, `payments`, `seats`…). | Grouping in evidence is wrong for any real system. | Derive entities from the service map / the failure itself. |

## P1 — operability

| # | Limitation | Fix |
|---|---|---|
| 6 | No logging at all (0 modules use `logging`). | Structured JSON logs to **stderr** (stdout is the MCP stdio channel), `QA_MCP_LOG_LEVEL`, `run_id`/`scenario` context, secrets redacted by the existing guard. |
| 7 | `health` always returns `ok`. | Readiness: store, queue (redis/memory), each open watcher's state and lag, worker pool. |
| 8 | No signal handling; a crash leaves runs `running` forever. | SIGTERM drains in-flight scenarios (bounded), closes watchers; on start, runs left `running`/`queued` by a dead process become `aborted` (or re-queued for the Redis queue). |
| 9 | No CI. | GitHub Actions: ruff, mypy, unit tests on every push; integration on the testbed nightly / manual. |

## P2 — scale and release

| # | Limitation | Fix |
|---|---|---|
| 10 | Store defaults to SQLite; several workers share one file. | Documented and tested Postgres store (`asyncpg` is already a dependency). |
| 11 | No resource bounds per run (report size, captured payloads, concurrent runs). | Caps with clear truncation markers. |
| 12 | Release: version 0.2.0, no published image, no dependency audit. | Tagged releases, pinned Docker image, `pip-audit`, SBOM. |
| 13 | Recovery is untested. | Integration tests that stop Kafka / Postgres mid-run and assert `infra`, then recovery. |

## Order of work

P0 (1–5) first, in one branch, because each one can produce a wrong verdict. Then P1, then P2.

## Status (0.3.0, 2026-12-18): all 13 done, no breaking changes

| # | Done | Where | Test |
|---|---|---|---|
| 1 | Supervisor with backoff + liveness probe for every background watcher; lossless resume where the source allows (Kafka/CDC offsets, Mongo resume token, binlog position, Oracle id, logical slot), a recorded gap otherwise (Redis keyspace, NATS core, RabbitMQ tap) | `watchers/health.py`, each watcher | `test_production_p0.py`, `integration/test_recovery.py` |
| 2 | `Ring.lost_since`, `dropped`; `QA_MCP_RING_SIZE` (default 20000) | `watchers/ring.py` | p0 |
| 3 | `committed_checked`, NATS `ack_errors`, CDC refresh noted, Mongo stream errors raise | watchers, `runner/side_effects.py` | p0 |
| 4 | `Failure.kind = "infra"`, run status `error` when only infra, `infra` count in snapshots, JUnit `<error>`, ⚠️ in HTML, prompt | `runner/infra.py`, `engine/runs.py`, `reports/render.py`, `journey/run.py` | p0 |
| 5 | Entities from expectation labels | `analysis/evidence.py` | p0 |
| 6 | Scrubbed structlog + stdlib logs to stderr, level/format env, context binding, lifecycle events | `secrets/logging.py`, `engine/runs.py`, `engine/worker.py` | p1 |
| 7 | `health` (+watchers, degraded, uptime) and `readiness` (store, queue, workers, watchers) | `server.py`, `readiness.py` | p1, `scripts/mcp_smoke.py` |
| 8 | Run owner, orphan abort on start, SIGTERM abort on stop, worker drain; interrupted jobs stay pending | `engine/runs.py`, `server.py`, `engine/worker.py` | p1 |
| 9 | GitHub Actions: checks, audit, MCP smoke, nightly integration | `.github/workflows/` | — |
| 10 | Postgres store: TIMESTAMPTZ, atomic finish, idempotent migration | `store/db.py`, `testbed/seed.sh` | `integration/test_store_postgres.py` |
| 11 | Payload cap, concurrent-run cap (existing: 20 matches / 5 near misses / 2 KB excerpt, 5000 scenarios, 3600s load) | `watchers/ring.py`, `engine/runs.py` | p1 |
| 12 | v0.3.0, release workflow (wheel, CycloneDX SBOM, GHCR image), hardened Dockerfile + `.dockerignore` | `Dockerfile`, `.github/workflows/release.yml` | — |
| 13 | Pause Kafka / Redis mid-check: `infra`, then recovery | `tests/integration/test_recovery.py` | integration |

Not verified here (no Docker in the build VM): the integration tests above, the Docker image build, and the
GitHub workflows. Run `pytest tests/integration` on the testbed and push a branch to see CI.

## Operating qa-mcp

| Variable | Default | Meaning |
|---|---|---|
| `QA_MCP_LOG_LEVEL` | `info` | `debug`, `info`, `warning`, `error` |
| `QA_MCP_LOG_FORMAT` | `kv` | `json` for log shippers (the Docker image sets `json`) |
| `QA_MCP_WATCHER_PROBE_S` | `5` | how often each watcher checks its dependency answers |
| `QA_MCP_RING_SIZE` | `20000` | events kept per watcher; overflow is reported as `infra` |
| `QA_MCP_MAX_EVENT_BYTES` | `1048576` | larger payloads keep top-level fields only (`_truncated`) |
| `QA_MCP_MAX_CONCURRENT_RUNS` | `20` | `0` = no limit |
| `QA_MCP_SHUTDOWN_GRACE_S` | `60` | worker drain time on SIGTERM |
| `QA_MCP_DB` | SQLite in reports | `postgresql+asyncpg://user:pass@host/qa_store` when several workers/servers share results |

Reading results:
- `failed` — at least one expectation was checked and is wrong: a defect (or a wrong scenario).
- `error` — nothing was shown wrong; qa-mcp could not check (failure kind `infra`), or the run was aborted. Look at
  `readiness`, fix the dependency, re-run.
- A step can have both: real failures always win, so the run is `failed`.

Before a large suite: call `readiness`; start when `ready` is true. During a run, `health.degraded` names watchers
that are reconnecting.

Known limits: a run is judged orphaned only on the host that started it; with external workers and a restarted
server the run is finished as `error` even if workers complete its scenarios later (re-run it).
