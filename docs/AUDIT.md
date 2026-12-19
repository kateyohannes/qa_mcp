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
- No `v0.1.0-mvp` / `v1.0.0` git tags. Package version is `0.2.0`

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
| B5 one job stream | ✅ two external workers, 50 scenarios, reclaim | `33d09e7` plus `tests/integration/test_external_workers.py` |
| H2 lint/format | ✅ (clean at `070185d`) | `71d6ff4`, `070185d` |
| B7 generic security/fuzz | ✅ config-driven; demo values live in `examples/environments/local.yaml` | this change |
| B6 CDC + NATS consumed_by | ⚠️ **partial** (see the revalidation at `070185d`): `cdc` watcher and JetStream ack check. Debezium Connect is the `cdc` compose profile. `oracle_poll` stays the dev fallback | this change |
| H3 reports retention | ✅ `qa-mcp-cli prune` | this change |
| H4 version 0.2.0 | ✅ `CHANGELOG.md` | this change |

**B1 note:** tool results no longer include the approval code. `qa-mcp-cli pending` prints it on a terminal, and `qa-mcp-cli approve` asks the human to type it. **Required human setup:** Claude Code deny rules for `Bash(qa-mcp-cli approve:*)` and `Bash(qa-mcp-cli pending:*)`.

### Still human work
The real ticketing eval, the 24-hour soak, three Jenkins nights, the deny rules above, and the release tags are not done. The two-worker 50-scenario reclaim test is still not part of the automated suite. Version 0.2.0 is not a v1.0 tag.

---

## 2026-12-17: revalidation at `070185d` (v0.2.0)

Clean `git archive HEAD` checkout.

| Check | Result |
|---|---|
| Unit tests (no Redis, no k6) | **173 passed, 10 skipped** (same legitimate skips as before) |
| ruff check / format | clean / clean (126 files) |
| mypy strict | clean (80 files) |
| Integration tests | not run in audit (no Docker). New: `test_external_workers.py`, JetStream ack test in `test_gaps.py` |
| Probe: approval tools | `set_baseline` / `apply_map_patch` return `approval_required` **without** `code` ✅ |
| Probe: B7 | no hardcoded `/orders`, `/auth/login`, `alice`/`bob` in `ext/security.py` / `ext/fuzz.py` ✅ |
| Probe: prune | protects baselines, queued/running runs and pending map patches ✅ |

### Corrections to the table above
- **B6 is partial, not ✅.** NATS JetStream `consumed_by` is done and integration-tested. CDC: the `CdcWatcher` + Debezium envelope parsing are unit-tested, and Kafka Connect is in the `cdc` profile. **But** no connector is registered (`seed.sh` doesn't do it), no integration test proves a DB change flows through Debezium → `cdc` → an assertion, and there's no Oracle Debezium connector config. For the CBE Oracle stack, this is the remaining gap.
- Minor: `apply_map_patch` with an unknown `patch_id` creates an approval request instead of failing fast.

### Verdict at `070185d`
- **Ready** as v0.2.0 for use on the **test bed and non-production environments**, operated by a person: all safety blockers (B1–B5, B7) are fixed and unit-verified.
- **Not yet v1.0 / production-grade:** B6 CDC isn't proven end to end, the integration suite hasn't been re-run in an audit, and the human tasks are open (deny rules, real-flow eval, 24h soak, 3 Jenkins nights, tags).
- **Phase 9 (journeys) can start.**

---

## 2026-12-17: end-to-end gap analysis and fixes (on top of `5cc909b`, uncommitted)

The journey traced: API call → orders table → Kafka event → consumed → consumer's DB write → next hop.

### Bugs found and fixed
| # | Gap | Fix | Test |
|---|---|---|---|
| E1 | `collect_side_effects`: the nats/rabbit windows were nested under `if step.expect.kafka`, so NATS-only steps always got 2s. DB-only (CDC) steps got 2s | `collect_window()`: max of every `within`. `DbExpect.within`. cdc defaults to 10s | `test_e2e_gaps.py` |
| E2 | NATS expectations ignored `match` and trace (any message passed) | `_nats` narrows by trace and `match`. JSON payloads become fields | `test_e2e_gaps.py` |
| E3 | DLQ check hard-coded `order.dlq` and `context["order_id"]` (in the watcher too) | `KafkaExpect.dlq` (default `<topic>.dlq`). A DLQ hit = same trace or the same payload as our message | `test_e2e_gaps.py`, `test_phase3_match.py` (config now names `dlq: [order.dlq]`) |
| E4 | CDC entities `public.orders` never matched `table: orders` | `entity_is()`: qualified or case-insensitive match | `test_e2e_gaps.py` |
| E5 | CDC watcher: subscribed only the first arm's topics, raced partition assignment, shared a group id across instances, and missed lazily created Debezium topics | manual assignment, per-arm topics, end-offset floors, metadata refresh for new topics | `test_cdc_nats.py`, `tests/integration/test_cdc.py` |
| E6 | `apply_map_patch("unknown")` created an approval. Patch ids weren't validated | fail fast, plus a hex id check | `test_e2e_gaps.py` |
| E7 | Untraced fallback could give false passes | journeys: strict. Plain `expect`: `Environment.strict_correlation` | `test_e2e_gaps.py`, `test_journey.py` |

### Missing pieces added
- **B6 end to end:** Debezium Postgres connector registration (`testbed/debezium/`, `seed.sh`), CDC integration tests, Oracle LogMiner setup + `oracle-cdc` profile + opt-in test
- **Phase 9 journeys:** see `docs/phases/phase-9-journeys.md` (status block)

### Verification
| Check | Result |
|---|---|
| Unit tests | **214 passed, 11 skipped** (no Redis, no k6) |
| ruff check / format | clean |
| mypy strict | clean (85 files) |
| Integration | 10 new tests **collect**. Compose YAML, connector JSON and shell scripts parse. **Not executed** (no Docker in the audit environment) |

### To confirm on the test bed
```bash
docker compose -f testbed/docker-compose.yml --profile cdc up -d --build && ./testbed/seed.sh
uv run pytest -m integration          # includes test_journey.py and test_cdc.py
# optional Oracle:
docker compose -f testbed/docker-compose.yml --profile oracle-cdc up -d --build
docker compose -f testbed/docker-compose.yml exec -T oracle bash < testbed/oracle/setup-logminer.sh
./testbed/seed.sh && QA_MCP_ORACLE=1 uv run pytest -m oracle
```
Unverified assumptions to watch: whether the Debezium 3.0 image already ships ojdbc (the `connect-oracle` Dockerfile adds
ojdbc11 21.9.0.0 from Maven Central), and that `setup-logminer.sh` can restart the gvenzl container's database in place.

---

## 2026-12-17: Claude Code limitations lifted (uncommitted, on `e2e-journeys`)

| Limitation | Change | Safety |
|---|---|---|
| Long runs needed polling | `Engine.wait_until_done`, tool `wait_for_run(run_id, timeout_seconds≤900)`, `start_run(..., wait_seconds)`. Progress notifications on every change + a 5s heartbeat. Summary returned when finished | `run_id` validated (ids test covers the new tool) |
| Configs only from the qa_mcp folder | `QA_MCP_CONFIG_ROOTS`: environments, scenarios, suites, load and maps load from human-set roots. Relative paths resolve against them. Suites glob in them. `load_map(None)` prefers a root's `service-map.yaml` | set only through the server's environment. Roots must exist. `/` and `$HOME` refused. Paths outside the roots are still refused |
| Redis needed even locally | `QA_MCP_QUEUE=auto` (default): Redis if it pings (re-probed every 30s), else in-process. External mode always Redis. `start_run` reports the queue used | unchanged |
| Self-approval risk in Claude Code | `.claude/settings.json` ships deny rules for `qa-mcp-cli approve/pending` | the human still has to keep them |

Verification: 228 unit tests passed (9 new in `tests/unit/test_claude_code_limits.py`), ruff and mypy clean.
`tests/integration/test_gaps.py::test_default_queue_is_redis` still holds when Redis is running (auto → redis).

---

## 2026-12-17: external gap list (17 items), batch A fixed (uncommitted, on `e2e-journeys`)

Source: a user-supplied review of qa-mcp's own gaps. Each claim was checked against the code first.

| # | Gap | Verdict | Status |
|---|---|---|---|
| 1 | `qa_mcp.server:main` missing | **confirmed, breaking**: `uv run qa-mcp` could not start | ✅ fixed. `test_entrypoint.py` checks every project script. The server answers MCP `initialize` over stdio |
| 2 | HTTP-only steps (no WS/SSE/TCP) | confirmed | ⬜ batch B |
| 3 | journeys follow Kafka only | confirmed | ✅ `broker: kafka\|nats\|rabbit` on publishes; consumers inherit it; per-broker arming and consume checks |
| 4 | dead-letter checks Kafka-shaped | confirmed | ✅ `dead_letter_hits` for Kafka topics, NATS subjects, RabbitMQ `exchange/routing_key`; journeys (`ConsumeSpec.dlq`) and expectations (`NatsExpect.dlq`, `RabbitExpect.dlq`) |
| 5 | correlation fixed to `traceparent` | confirmed | ✅ `Environment.correlation`: extra request header, message headers, payload fields, DB columns. Effects carry `correlation: trace\|untraced` |
| 6 | no Cassandra/ClickHouse/search/object-store watchers | confirmed | ⬜ batch B (generic HTTP/SQL probe) |
| 7 | Postgres per-database CDC; Debezium unproven; Oracle poll is a fallback | confirmed | ⬜ batch B (multi-DB). Proof needs the test bed |
| 8 | Redis exact keys only | confirmed | ✅ globs, hash `field`, `value`, `ttl_min/ttl_max`, `connection` |
| 9 | RabbitMQ ack counter only | confirmed | ✅ `RabbitTapWatcher` (exclusive auto-delete tap queue; bodies, routing key, headers, correlation_id). Acks are still queue-level (labelled so) |
| 10 | fuzz/security need prior config; no auth discovery; no OTP from mail/SMS | confirmed | ⬜ auth discovery in batch B. OTP-from-inbox **not planned** (use static test tokens in Vault) |
| 11 | load tests skip the async path | confirmed | ⬜ batch B |
| 12 | discovery doesn't propose routes/on_consume; `$.row` never filled | confirmed | ✅ `$.row` = row of the latest passed sibling db hop. ⬜ discovery proposals in batch B |
| 13 | fixed 300s cap, cut-off hops shown as skipped | confirmed | ✅ `Step.journey_cap` (bounded by `QA_MCP_JOURNEY_MAX_CAP`, default 3600s). Waiting hops → `still_running` |
| 14 | no multi-service driving by itself; no browser/mobile | partly by design | not planned: scenarios carry ids via `extract`, and the AI writes them. Use a Playwright MCP for browsers |
| 15 | production read-only, approvals need a person | **intentional** | no change |
| 16 | default execution runs workers in the MCP process | confirmed | ⬜ batch B (spawned local workers) |
| 17 | live proof incomplete; a perf regression flags a co-moving step | confirmed | needs the test bed run. ⬜ regression attribution in batch B |

New dependency: `aio-pika` (lock adds aio-pika 10.2.7, aiormq 7.2.6, pamqp 6.0.0; nothing else changed).
Verification: **252 unit tests passed** (new: `test_entrypoint`, `test_correlation`, `test_brokers`,
`test_redis_assertions`, journey cap/`$.row`), ruff and mypy clean, 53 integration tests collect (not run).

---

## 2026-12-17: external gap list, batch B fixed (uncommitted, on `e2e-journeys` after `643fd87`)

| # | Gap | Change | Test |
|---|---|---|---|
| 2 | HTTP-only steps | `Step.protocol: http\|ws\|sse\|tcp`, `send`, `receive {count, within, match, delimiter}`. The first matching message feeds `extract` and journeys. Sending on ws/tcp counts as a write for the production policy | `test_stream_steps.py` (real local WS/SSE/TCP servers) |
| 6 | stores with no watcher | `expect.probe`: polled `http` (new `http` connection kind, headers with secret refs) or read-only `sql` (postgres/mysql/oracle, named params, SELECT/WITH only) with JSONPath/column checks, `status`, `rows`, `within` | `test_probe_multidb.py` |
| 7 | one Postgres database per connection | `database:` on `expect.db` and journey writes. One watcher per (connection, database), sourced `conn/db` | `test_probe_multidb.py` |
| 10 | no auth discovery | tool `discover_auth(service, env?)`: schemes, secured/public endpoints, login route, a draft `security:` section (secret refs only), optional live enforcement probe. **Bug fixed along the way:** operations inheriting document-level `security` were treated as public, so `run_security_checks` skipped them | `test_discovery_b.py` |
| 11 | load tests skip the async path | `LoadTest.sanity_journey` (default on): after waiting for consumer lag to drain (`sanity_drain`, default 60s), the post-load sample runs `journey: auto` on mapped routes. `sanity.journeys` reports per-hop pass/fail and p95 hop latency | `test_load_b.py` |
| 12 | discovery doesn't propose routes/on_consume | tool `propose_journeys(service, repo?)`: drafts from OpenAPI mutating routes, response id keys, declared tables, AsyncAPI roles and producer/listener code. Returns a JSON Patch for `propose_map_patch` (human approval) | `test_discovery_b.py` |
| 16 | runs inside the MCP process | `QA_MCP_EXECUTION=spawn`: the server starts `QA_MCP_SPAWN_WORKERS` `qa-worker` processes (logs in `reports/workers/`), stopped on exit. Without Redis it falls back to in-process with a warning. `start_run` reports `execution` | `test_spawn.py` |
| 17 | co-moving step flagged as a regression | latency regressions are attributed: the largest rise is primary, and others under 50% of it are `knock_on_of` and not flagged. Error-rate regressions are always flagged | `test_load_b.py` |

Not planned (reasons in the batch A table): #14 browser/mobile, #15 (intentional), OTP from mail/SMS, native
Cassandra/Scylla drivers. Still needs the test bed: live proof for CDC, journeys, spawned workers.

New dependency: `websockets` 17.4 (lock additions only). Verification: **287 unit tests passed**, ruff/mypy clean
(91 files), 53 integration tests collect, and an MCP stdio session lists 45 tools.

---

## 2026-12-18: follow-up review of six remaining limits (uncommitted, on `e2e-journeys`)

All six statements were accurate for the code at the time. Changes:

| # | Statement | Verdict | Change |
|---|---|---|---|
| 1 | NATS/RabbitMQ dead letters opt-in | **gap, closed** | NATS: JetStream `MAX_DELIVERIES` / `MSG_TERMINATED` advisories are watched for every armed durable and fail the consume hop (and a `consumed_by` expectation) for that sequence. RabbitMQ: the queue's dead-letter exchange/routing key is read from its arguments or effective policy (management API) and tapped by default. An explicit `dlq` still wins |
| 2 | untraced events can pass on `match` alone / with nothing | **gap, closed** | `_narrow` accepts untraced events only when the expectation has `match` fields (Redis keys count as specific). Rejections are tagged `correlation: untraced-rejected`. Strict mode unchanged. `test_e2e_gaps` was changed on purpose |
| 3 | fuzz needs a loaded spec; security needs a section; no OTP | **gap, closed** | `ensure_loaded` fetches the OpenAPI from the base URL (`/openapi.json`, `/v3/api-docs`, `/swagger.json`, `/openapi.yaml`, `/api-docs`). Security checks without a section run missing/invalid-auth and verbose-error checks with an auth header derived from the spec (IDOR and mass assignment are listed as skipped). `capture_code` reads a new one-time code from a **test** mail/SMS catcher (`http` connection, refused on production). Real inboxes are still out of scope |
| 4 | no browser/mobile; multi-service flows are YAML | by design | unchanged: qa-mcp tests APIs and their dependencies. Pair it with a browser MCP (e.g. Playwright) in the same Claude Code session for UI flows |
| 5 | production restricted; three actions need a person | by design (safety) | unchanged |
| 6 | fixed 300s cap, depth ≤ 20 | **gap, closed** | `journey_cap: auto` (new default) = slowest chain of hop `within`s + 30s (min 60s), bounded by `QA_MCP_JOURNEY_MAX_CAP`. Depth limit 50. Hops after a `still_running` hop are reported as skipped because of it |

Verification: **304 unit tests passed** (new `tests/unit/test_gaps_round3.py`), ruff/mypy clean, 53 integration tests collect.


## Integration run 1 (2026-12-18): 48 passed, 1 failed, 3 errors, 1 skipped

| Result | Cause | Fix |
|---|---|---|
| 3 errors, `test_cdc.py` | Debezium's Postgres connector uses `plugin.name: pgoutput`; the testbed Postgres was started with `output_plugin_libraries=wal2json`, which refuses every other output plugin, so the replication slot could not be created. | Compose allows `wal2json,pgoutput`. `register.sh` restarts FAILED tasks. **Recreate the postgres container** (`docker compose up -d --force-recreate postgres`) — the flag is a server start option. |
| failed, `test_phase5::test_slow_buy_regresses_against_the_baseline` | Not a k6 threshold (all ok, `k6_exit 0`). The healthy baseline was marked failed by the post-load sanity sample (`sanity_journey`, on by default since batch B). `sanity.journeys` showed two causes: (a) `payment-svc consumes order.created` timed out with **178 messages of consumer lag** left by the load — the sample started before the backlog drained, so its event waited behind 178 others past the 15s `within`; (b) `notification-svc publishes notification.sent` timed out even though notification-svc consumed and wrote — the step's plain `kafka:` expectations re-armed the Kafka watcher with only their own topics, dropping the journey's `notification.sent`. | (a) `sanity_drain` (default 60s) waits for every flow consumer group to reach lag 0 before sampling; if it does not, the sample fails with the lag figures. (b) the watcher keeps the union of armed topics. |

Not a failure: 249 `pymysqlreplication` deprecation warnings (third-party, harmless). The Oracle CDC test is skipped unless the `oracle-cdc` profile runs.

Verification: **309 unit tests passed** (new `tests/unit/test_integration_fixes.py`), ruff/mypy clean. Integration needs a re-run on the test environment.


## Production readiness, 0.3.0 (2026-12-18)

All 13 items in `docs/14-production-readiness.md` are done without breaking changes (additive fields, a new
failure kind and tool, env-configurable limits). Problems found while doing it, beyond the original list:
- Kafka re-arm rebuilt the consumer at `latest`, skipping messages published during the rebuild → offset seek.
- aiokafka never raises on a lost broker, Redis/Mongo reads look idle on a hung socket → liveness probes.
- Mongo `_next_change` swallowed every error, so a dead change stream looked idle forever.
- `qa-worker` acked a job in `finally`, so a worker stopped mid-job lost it; a handler exception ended the worker.
- Postgres store could not work: aware datetimes into `TIMESTAMP` columns are refused by asyncpg.
- `COPY . .` without `.dockerignore` put `.env` and reports into the image; the image ran as root.

Verification: **335 unit tests passed** (`test_production_p0.py`, `test_production_p1.py`), ruff/mypy clean,
schemas unchanged, `scripts/mcp_smoke.py` lists 46 tools over stdio, 56 integration tests collect (new:
`test_recovery.py`, `test_store_postgres.py`). Integration, image build and workflows need Docker / GitHub.


## Integration run 2 and gap fixes (2026-12-18)

Run on the local test bed (`--profile cdc`), Docker 29.9.3, k6 installed. `-m "integration and not oracle"`:
**55 passed, 1 failed** (56 selected).

| Result | Cause | Fix |
|---|---|---|
| 2 failed, `test_cdc.py` (before the fix) | Not Debezium: the connector was RUNNING and the topic offsets moved on insert. aiokafka's `consumer.topics()` fetches metadata without storing it, so `partitions_for_topic()` returned None for the existing `cdc.public.orders`; the watcher assigned nothing and never retried. | `watchers/kafka_meta.topic_partitions()` reads topics and partitions from one fetch; a topic listed without partitions waits for the refresh. `list_topics` had the same bug (0 partitions). All 3 CDC tests pass. |
| 1 failed, `test_phase2::test_phase2_hundred` | 9/100 scenarios: `pg_main payments INSERT not met`. payment-svc did not write in time after the earlier tests restarted it. | None needed in qa-mcp: the test passes twice when run alone (30s, 25s). **Order-dependent flake in the test bed**; a drain/settle step before it would remove it. |

Other gaps fixed in the same change (see CHANGELOG "Unreleased"):
- `prune` protected runs read from SQLite only, so with the Postgres store it could delete baselines and live runs.
  Now both stores; unreadable store → nothing deleted.
- Retention runs at server start. `readiness.approval_guard` and `qa-mcp-cli doctor` check the deny rules.
- Optional backends are extras; a base install (no extras) was verified to start and list 46 tools.
- `QA_MCP_TRANSPORT=http`: streamable HTTP behind a required bearer token, verified live (401 without the token,
  46 tools with it).
- `scripts/mcp_smoke.py` mypy errors; shutdown on a never-used store warned `no such table: runs`.

Verification: **351 unit tests passed**, 12 skipped; ruff and mypy strict clean (100 files).

Still open (human or out of scope here): real-flow eval, 24h soak, three unattended Jenkins nights, release tags,
the Oracle CDC test (`QA_MCP_ORACLE=1`, `oracle-cdc` profile). Large modules (`server.py`, `engine/runs.py`,
`runner/side_effects.py`, ~750 lines each) were left as they are.


## Hard-coded values review (2026-12-18)

A sweep of `src/` for hosts, ports, names, paths and timeouts found seven problems that would break or mislead on
a real project. All are fixed with configuration and unchanged defaults (CHANGELOG "Unreleased"):
1. `project_root()` assumed a source checkout; an installed wheel used `.venv/lib/python3.12` (confirmed). Now
   `QA_MCP_HOME` → checkout → `~/.qa-mcp`; the rule files ship in the package.
2. Six tools read the bundled demo `examples/service-map.yaml` instead of the project's map.
3. The Kafka watcher always subscribed `<topic>.dlq`, and aiokafka's metadata request sets
   `allow_auto_topic_creation=True`, so qa-mcp created topics in the system under test (the test bed has
   `*.dlq` topics no service writes). It now subscribes only to existing topics.
4. RabbitMQ management API fixed to `http://<host>:15672`.
5. Runs recorded qa-mcp's own git commit.
6. Fixed HTTP timeouts, and no environment-wide wait scale.
7. CDC topics assumed Postgres naming (`<prefix>.public.<table>`).

Verification: **380 unit tests passed**, 12 skipped; ruff and mypy strict clean; schemas regenerated; base install
(no extras, no checkout) serves 46 tools with its home in `~/.qa-mcp`. Integration: **54 passed, 1 failed**, the
same order-dependent `test_phase2_hundred` flake as before (2/100 `payments INSERT not met`).

Not changed (low risk): Postgres trigger mode accepts only unqualified tables, load-test data supports only
`event_ids`, consumer lag uses the first Kafka connection, unused `event_id` parameter on `run_security_checks`.
