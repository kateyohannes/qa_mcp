# Audit log

## 2026-12-17: full documentation audit

Scope: README, docs 01–09, all 9 phase guides. Checked: technical accuracy, consistency
between docs, internal links, code-block structure.

**Result:** structure, links and code blocks OK. 13 technical issues found and fixed.

| # | File | Issue | Fix |
|---|---|---|---|
| 1 | phase-3, 09 | psycopg 3 does **not** support the logical replication protocol | psycopg2 `LogicalReplicationConnection` for streaming, psycopg 3/asyncpg for queries |
| 2 | phase-0 | official `postgres:16` image has no wal2json plugin | test bed Postgres built from a Dockerfile installing `postgresql-16-wal2json` |
| 3 | phase-0, phase-1 | test bed password `qa` was shorter than the redactor's minimum length, so the leak test could never check it | long unique test secrets. Redactor minimum raised to 8 chars and documented |
| 4 | phase-0 | `vault kv put` inside the container would fail (defaults to HTTPS, no token) | `VAULT_ADDR=http://127.0.0.1:8200` + `VAULT_TOKEN` passed |
| 5 | phase-0 | Mongo replica set advertises `mongo:27017`, which the host can't reach | host URL uses `directConnection=true` |
| 6 | phase-0 | server imported `__version__`, which `uv init` doesn't create | added to `__init__.py` |
| 7 | phase-0 | pydantic field `json` shadows a BaseModel method | renamed `json_` with alias `json`, plus `populate_by_name` |
| 8 | phase-0 | Phase 2 needs per-service concurrency limits, but the Environment model lacked them | added `concurrency_per_service` |
| 9 | phase-1, 09 | FastAPI emits OpenAPI **3.1** (JSON Schema 2020-12), which fastjsonschema doesn't fully support | validator chosen by spec version, `jsonschema` 2020-12 for 3.1, `jsonref` fallback |
| 10 | phase-1 | Vault ref format didn't say how the KV v2 mount is split from the path | format `vault:<mount>/<path>#<key>` + hvac call documented |
| 11 | phase-3 | Redis reports `DECR` as `decrby`, so `op: decr` would never match | op normalization table required |
| 12 | phase-3 | Debezium Oracle needs the JDBC driver added and `database.pdb.name` for CDB; Docker `since` takes Unix seconds; socket access is root-level | notes added |
| 13 | phase-6, 09 | `pathspec` used but not installed. Tool catalog in 09 was missing tools defined in the phase guides | install added, catalog synced |

## 2026-12-17: Phase 0 library check

The official `mcp` package resolved to **2.3.0**. `mcp.server.fastmcp.FastMCP` is gone.
Importing it raises `ModuleNotFoundError` and points at `MCPServer`.

| # | File | Issue | Fix |
|---|---|---|---|
| 14 | phase-0, server.py | `FastMCP` was renamed in mcp 2 | `from mcp.server.mcpserver import MCPServer`; `MCPServer("qa-mcp", version=__version__)` |
| 15 | demo services | `kafka-python` 2.0.2 raises `ModuleNotFoundError: kafka.vendor.six.moves` on Python 3.12 | demo images use `kafka-python-ng` 2.2.3, same `kafka` import |

Runtime is pinned to Python 3.12 (`requires-python >= 3.12`, `.python-version`). Redpanda and Jaeger images are pinned (`redpandadata/redpanda:v24.3.1`, `jaegertracing/all-in-one:1.62.0`) so the test bed does not float on `latest`. NATS and Jaeger images have no shell, so they have no Compose healthcheck.

## 2026-12-17: Phase 2 library check

`junit-xml` 1.9 writes the XML string Jenkins archives. The unit test checks suite count, case count, failure text, and `system-out` trace ids. A full JUnit XSD is not vendored. `suites/smoke.yaml` globs `examples/scenarios/**/*.yaml` because that is where the scenario files live. `Context` is `mcp.server.mcpserver.Context` (mcp 2.3.0). SQLAlchemy's asyncio API needs the `sqlalchemy[asyncio]` extra (`greenlet`); `sqlalchemy` alone raises `ImportError` on import.

## 2026-12-17: Phase 3 library check

The PyPI distribution is `oracledb`, not `python-oracledb`. `psycopg` 3 is used for queries. Logical replication uses `psycopg2` because psycopg 3 still has no replication protocol. `seats UPDATE count: 2` matches either two events or one event whose numeric before/after delta is 2 (the seat counter). `BUG_DLQ` also skips the payments insert, so that expectation fails along with the DLQ check. payment-svc commits Kafka offsets itself; kafka-python's auto-commit interval is 5 seconds, which is the same window the scenario allows. Redis 7 emits `incrby` for `DECRBY` (DECRBY is implemented as INCRBY), so `op: decr` matches that event. wal2json is not usable as a logical output plugin until `output_plugin_libraries=wal2json` is set. Postgres collect reads `qa_audit` where `id` is greater than the id taken at arm time. A background poll into the ring dropped rows when many scenarios armed the same watcher. aiokafka 0.15 `describe_consumer_groups` returns `DescribeGroupsResponse_v2`; members live on `response.groups[0]`, not on the response itself. payment-svc sets a 6s session timeout so a recreated consumer can reach a stable group of one member inside the test wait.

## 2026-12-17: Phase 4

Demo services propagate `traceparent` but do not export OTLP spans, so a Jaeger lookup usually returns no trace and the evidence field stays null. The lookup is still attempted at `QA_MCP_JAEGER` (default `http://127.0.0.1:16686`). `httpx` was already a dependency. order-svc now rejects `qty < 1` with 422, returns 409 when seats cannot cover the order, and replays an `Idempotency-Key` from memory. Purchase tests reseed event 42 because that sold-out check is real.

## 2026-12-17: Phase 5

k6 on this machine is **2.2.0**. `--summary-export` writes metric stats flat on the metric object (`med`, `p(95)`), not under a `values` key. A threshold boolean of `true` means the threshold was crossed. Tagged series such as `http_req_duration{step:buy}` are emitted only when some threshold names that tag, and `p(95)` is present only when `K6_SUMMARY_TREND_STATS` includes it. `k6 run --out json=` writes plain JSON; the runner gzips that file after the process exits. The load files point at `examples/scenarios/ticket_purchase.yaml`. Integration uses `load/purchase_smoke.yaml` (constant VUs, 8s). `load/purchase_ramp.yaml` is the 1m/3m/1m profile and is only inspected, not executed. `aiodocker` `stats(stream=False)` returns a list of one sample. Docker `update --cpus` shows up as `HostConfig.NanoCpus`; saturation is cores used divided by that quota. Consumer lag uses the service name as the Kafka group (`payment-svc` on `order.created`). A p95 rise under 10ms is treated as percentile noise, so the 15% rule does not flag a fast step that moved by a couple of milliseconds.

## 2026-12-17: Phase 6

`jsonpatch` 1.49 applies the map patch. `pathspec` still accepts `gitwildmatch`, but that name is deprecated, so the classifier uses the `gitignore` style. `git fetch` is best-effort and a repo with no remote does not fail the diff. AsyncAPI 2 `publish` means the service publishes that channel. Container drift matches the map's container field with the same substring match as the Docker log reader (`order-svc` finds `testbed-order-svc-1`). Vault checks list path names only. On the fixture repo, five of the six classification commits are skip or auto-handle; only the Kafka topic rename needs AI review.

## 2026-12-17: Phase 7

The queue is Redis Streams (`XADD` / `XREADGROUP` / `XAUTOCLAIM`), not NATS. `uvloop` is installed in the worker process. `orjson` encodes the audit log. `prometheus-client` serves the metrics registry. `asyncpg` is the Postgres driver for `QA_MCP_DB=postgresql+asyncpg://...`; the default store is still SQLite. OpenAPI validators are compiled once per service and source. Ephemeral isolation returns a compose project name and does not start Testcontainers. A 1,000-job Redis run with 4 consumers finished in the integration test. The 24-hour soak and the three unattended Jenkins nights were not executed.

## 2026-12-17: Phase 8

`schemathesis` 4.36.3. `run_schemathesis` calls `schemathesis.engine.from_schema(...).execute()`. In that version a failing scenario is not marked final until shrinking finishes, and `max_failures` can stop the run before then, so the runner reads the scenario recorder directly. `checks="all"` keeps `not_a_server_error`, `status_code_conformance`, and `negative_data_rejection`. The other built-in checks stay off: `positive_data_acceptance` treats a documented sold-out 409 as a defect. There is no `oasdiff` binary. `check_contracts` is a small OpenAPI and AsyncAPI BACKWARD diff. The same diff is attached to gitwatch `auto_openapi` and `auto_asyncapi` changes, including the services that consume a broken channel. `get_failure_groups` labels a group flaky from the last 20 results of its scenarios on that run's environment. `network_delay` returns an error when the container has no `tc`. The integration test uses `stop`. RabbitMQ is not implemented. Notifications post to Slack only, and only when `QA_MCP_SLACK_WEBHOOK` is set. `BUG_500_ON_NEGATIVE_QTY` and `BUG_IDOR` are on order-svc. `qty` is no longer `Field(ge=1)`; the handler returns 422 for a non-positive qty when the bug is off, so `ticket_invalid` still passes. Login with a JSON `username` returns `user-{name}`; a body-less login still returns `demo-token`. The order owner is kept in memory because `orders` has no owner column. Pact is not implemented.

## 2026-12-17: live MySQL, Oracle, NATS, Docker stats, Redis default

`mysql-replication` 1.0.17 tails MySQL 8.0 row events (`SHOW MASTER STATUS` is gone in 8.4, so the image stays 8.0). `MysqlBinlogWatcher` with an empty URL still accepts `push()` for the unit test. Oracle uses `oracledb` thin mode and polls `qa_cdc`; the integration test creates that table and an insert trigger. This is not LogMiner and not a Debezium connector. `parse_debezium` is unchanged. NATS uses `nats-py` core subscribe; `collect` returns publishes after `arm`. `docker_stats` takes two `aiodocker` samples and returns the same fields as the load-test sampler. `Engine.start` queues on Redis stream `qa:jobs:<run_id>` unless `QA_MCP_QUEUE=memory`. The external `qa-worker` still listens on `qa:jobs`, so it does not take those jobs. `qa-mcp-cli soak --seconds` defaults to 86400 and exits 1 when RSS after warm-up grows more than 10%. A 90-second run on this machine returned `samples=90 grew=False`. The 24-hour soak was not executed, and `docs/evals/soak.png` was not written.

## 2026-12-17: MySQL bug row, RabbitMQ, Pact, notifications

payment-svc inserts `shop.payments` in MySQL unless `BUG_NO_MYSQL_INSERT=1`, and publishes `payments` to RabbitMQ. `BUG_NO_RABBIT_ACK=1` leaves that message unacked. `RabbitWatcher` reads `message_stats.ack` from the management API on port 15672. `examples/scenarios/payment_effects.yaml` expects both, so the purchase suite itself stays on its original checks. `check_contracts(..., kind="pact")` treats the first document as a Pact file and the second as the provider OpenAPI. `notify_run` always writes `reports/notifications/<run_id>.txt`. Slack, Telegram (`QA_MCP_TELEGRAM_BOT_TOKEN` and `QA_MCP_TELEGRAM_CHAT_ID`), and email (`QA_MCP_SMTP_HOST` and `QA_MCP_EMAIL_TO`) are added when those variables are set.

### Known assumptions (not errors, just open decisions)
- Language is Python (recommended, still unchecked in the 07 open decisions)
- Queue: Redis Streams in Phase 7 (NATS is the alternative)
- Library versions and APIs should be rechecked when each phase starts

### Readiness sign-off (2026-12-17)
- Docs 01–09, 9 phase guides, audit fixes: complete
- Prerequisites + pre-flight check documented in [START-HERE.md](START-HERE.md)
- No open decision blocks Phase 0
- Caveat: library APIs and versions were checked against known behaviour, not by running them. Recheck at the start of each phase (procedure in START-HERE §4)
- **Status: ready to start Phase 0**

---

## 2026-12-17: code audit (implementation phases 0–8)

Commits `c3a42ea`..`258130e`. About 12k lines in `src/` + `tests/`, 40 MCP tools, 2 prompts, 2 resources.

### What was run
| Check | Result |
|---|---|
| Unit tests (`-m "not integration"`) | **73 pass, 1 fail**. The failure is `test_k6_inspect_accepts_the_purchase_script`, because k6 isn't installed in the audit environment (it needs a skip-if) |
| Unit tests with default settings | 6 fail. They need a running Redis because `QA_MCP_QUEUE` defaults to `redis` |
| mypy strict | clean (74 files) |
| ruff check / format | 1 error (`reports/render.py:23` E501), 11 files not formatted |
| Integration tests | **not run in this audit** (needs the Docker test bed) |
| Secret leak scan of `reports/` (158 runs, 17 MB) for test bed secrets | none found |

### Good
- `guarded` wrapper: every tool output and exception is redacted, plus an audit log
- k6 gets secrets through `__ENV`, never written to the script. Postgres slots are dropped on close and orphans are cleaned up
- Production guard on `start_run` and `run_load_test`. A read-only suite allows GET only
- `docs/AUDIT.md` honestly records each phase's deviations

### Blockers (must fix before v1.0 / use on real systems)
| # | Issue | Where | Fix |
|---|---|---|---|
| B1 | **Approval gates can be satisfied by the AI itself.** `approved_by` / `confirm` are ordinary tool arguments | `set_baseline`, `apply_map_patch`, `inject_failure` | Approval outside the AI: MCP elicitation to the user, or approve only through the CLI / a signed approval file |
| B2 | **Production guard bypass.** No `is_production` check in the state-changing tools | `run_step`, `run_scenario`, `run_schemathesis`, `run_security_checks` | One `policy.check(env, action)` called by every tool that sends requests |
| B3 | **Path traversal.** `run_id` / `group_id` are joined straight into paths, so `write_report("../../x", ...)` writes outside `reports/` | `analysis/evidence.py`, `perf/runner.py` and the other `reports/<run_id>` readers | Validate IDs (`^[0-9a-f]{32}$`) and check the resolved path stays under `reports/` |
| B4 | **Environment allowlist bypass.** `resolve_named_file` accepts any existing file path | `paths.py` → `load_environment`, `load_scenario` | Environments only by name from `environments/` |
| B5 | **Scale-out workers never receive jobs.** The engine queues to `qa:jobs:<run_id>`, but `qa-worker` reads `qa:jobs` | `engine/queue.py`, `engine/worker.py` | One stream (or worker discovery of run streams). Integration test: external worker completes a run |
| B6 | **Oracle CDC is a polled trigger table**, not Debezium/LogMiner. NATS has no JetStream "consumed" check | `watchers/oracle.py`, `watchers/nats.py` | Debezium Oracle connector → existing `parse_debezium`. JetStream consumer info |
| B7 | **Security checks and fuzzing are demo-specific**: hardcoded `/orders`, logins with only a username and no secret refs, Schemathesis unauthenticated at `/openapi.json` | `ext/security.py`, `ext/fuzz.py` | Drive from the loaded OpenAPI + env secret refs. Configurable spec URL and auth |

### Phase checklist items not done
- Phase 4: evals were run on the **demo** services, not a real ticketing flow
- Phase 7: 24h soak, 3 unattended Jenkins nights, `docs/evals/soak.png`
- Phase 8: MySQL and RabbitMQ bug rows, Pact, and Slack/Telegram/email notifications are in the tree. The 24h soak is still open.
- No `v0.1.0-mvp` / `v1.0.0` git tags. Package version is still `0.0.1`

### Hygiene
- Default unit tests to `QA_MCP_QUEUE=memory` in `tests/conftest.py`. Skip k6 tests when k6 isn't installed
- Fix ruff. Add a retention policy for `reports/` (158 runs already)

### Verdict
**Ready as an MVP on the local test bed.** **Not ready** for v1.0, unattended CI, or any real or shared
environment until B1–B5 are fixed. For the CBE stack (Oracle), B6 is needed for real change detection.

---

## 2026-12-17: revalidation at `71d6ff4`

Clean `git archive HEAD` checkout, so only committed files are tested.

| Check | Result |
|---|---|
| Unit tests (no Redis, no k6) | **168 passed, 10 skipped**. The skips are the k6 test (not installed) and 9 ID-test cases where the payload is a legal service name (`"a"*33`), which is correct |
| mypy strict | clean (78 files) |
| ruff check | clean · `ruff format --check`: **1 file** (`src/qa_mcp/reports/render.py`) |
| Integration tests | not run (no Docker in the audit environment). **Run on the test bed** |
| Direct probes | `write_report("../../pwn")` → invalid run_id · `get_perf_summary("/etc/passwd")` → invalid run_id · `check_secrets("/etc/passwd")` → name not allowed · no files outside the reports root · `set_baseline` / `apply_map_patch` / `inject_failure` have no `approved_by`/`confirm` parameters |

Found and fixed along the way: `.gitignore` `reports/` also ignored `src/qa_mcp/reports/`, so before `71d6ff4` a fresh clone couldn't import `qa_mcp.reports`.

### Blocker status
| # | Status | Commit |
|---|---|---|
| H1 unit tests isolated | ✅ | `aff8d96` |
| B3 path traversal | ✅ | `f194538` |
| B4 allowlists | ✅ | `6f14f96` |
| B2 policy for every tool | ✅ (registry test `tests/unit/test_policy.py`) | `7318c8a` |
| B1 human approvals | ✅, see the note below | `1b7e45f` |
| B5 one job stream | ✅ code; **integration not re-run in audit** | `33d09e7` |
| H2 lint/format | ⚠️ 1 file still unformatted | `71d6ff4` |
| B7 generic security/fuzz | ⬜ open | — |
| B6 Oracle CDC via Debezium, NATS JetStream | ⬜ open | — |
| H3 reports retention | ⬜ open | — |
| H4 version 0.2.0 + CHANGELOG | ⬜ open (still `0.0.1`) | — |

**B1 note:** the approval `code` is returned in the tool result, so the AI can see it. That's acceptable because the gate is
`qa-mcp-cli approve` requiring an interactive TTY. But an agent with a shell could still run it in a pseudo-terminal, or
write to the approvals DB directly. **Required human setup:** a Claude Code deny rule for `Bash(qa-mcp-cli approve:*)`, and keep
the approvals DB outside folders the agent may edit. Optional hardening: don't return `code` to the AI, and show it only in the CLI.

### Verdict at `71d6ff4`
The safety blockers (B1–B5) are fixed in code. Still open: B7 (security/fuzz only on the demo), B6 (Oracle/NATS),
H3/H4, one formatting fix, an integration test run, and the human tasks (real-flow eval, soak, Jenkins nights, deny rule, tags).
**Phase 9 can start.**
