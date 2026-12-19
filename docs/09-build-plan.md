# 09 — Detailed build plan

> Each phase has its own step-by-step guide (build → test → confirm) in [phases/](phases/README.md).

This plan assumes **Python** (the recommendation in [04](04-language-and-performance.md)).
The timeline is for **one developer** and is a rough estimate (about 16 weeks to a
production-ready core). Every phase ends with something that runs and an acceptance
check. Don't start the next phase until the check passes.

---

## Tech stack

| Concern | Choice |
|---|---|
| Runtime | Python 3.12+, `uv` for env/deps |
| MCP | official `mcp` Python SDK (FastMCP) |
| Models / config | `pydantic` v2 (export JSON Schema for YAML editors) |
| HTTP | `httpx` (async) |
| OpenAPI | `prance` (+ `jsonref` fallback), `fastjsonschema` for OAS 3.0, `jsonschema` (2020-12) for OAS 3.1 |
| Templating / extraction | sandboxed `jinja2`, `jsonpath-ng` |
| Postgres | `psycopg` 3 / `asyncpg` for queries, `psycopg2` for logical replication streaming (wal2json) |
| MongoDB | `motor` |
| Oracle | Debezium → Kafka (plus `python-oracledb` for snapshots) |
| Kafka / Redpanda | `aiokafka` + admin client |
| NATS | `nats-py` (JetStream) |
| Redis | `redis.asyncio` |
| Docker | `aiodocker` |
| Vault | `hvac`, `python-dotenv` |
| Load | k6 (subprocess) |
| Tracing | OpenTelemetry + Jaeger (or Tempo) |
| Storage | SQLite first, then Postgres |
| Reports | JSON, `junit-xml`, HTML via `jinja2` |
| Logging | `structlog` with secret redaction |
| Testing | `pytest`, `pytest-asyncio`, docker-compose test bed |

## Repository layout

```
qa_mcp/
├── pyproject.toml
├── README.md
├── docs/
├── testbed/                    # docker-compose: demo services + infra
│   ├── docker-compose.yml
│   └── demo-services/          # order-svc, payment-svc (tiny, with known bugs)
├── schemas/                    # exported JSON Schemas (scenario, service map, env)
├── examples/
│   ├── environments/staging.yaml
│   ├── service-map.yaml
│   └── scenarios/ticket_purchase.yaml
├── src/qa_mcp/
│   ├── server.py               # MCP entrypoint, tool registration
│   ├── cli.py                  # `qa-mcp run ...` (same engine, no AI) for Jenkins
│   ├── config/                 # pydantic models: env, connections, service map, scenario
│   ├── secrets/                # resolver (env:, vault:) + redaction
│   ├── spec/                   # openapi + asyncapi loaders
│   ├── runner/                 # step executor, templating, extraction, assertions
│   ├── engine/                 # runs, queue, workers, scheduling
│   ├── watchers/
│   │   ├── base.py             # Watcher interface + ChangeEvent model
│   │   ├── postgres.py  mongo.py  redis.py  kafka.py  nats.py  cdc_debezium.py
│   ├── infra/docker.py         # logs, health, stats, failure injection
│   ├── perf/                   # k6 generator, runner, stats sampler, baselines
│   ├── analysis/               # failure grouping, evidence bundles, compare_runs
│   ├── discovery/              # repo scan, live-system introspection
│   ├── gitwatch/               # git diff, path→service mapping, classifier, map patch
│   ├── store/                  # results DB
│   └── reports/                # json, junit, html
└── tests/
    ├── unit/
    └── integration/            # runs against testbed/
```

---

## Phase 0: Foundations (week 1)

**Goal:** a skeleton that Claude can connect to, plus a test bed to develop against.

1. Create the project with `uv init`. Add ruff, mypy, pytest and pre-commit.
2. Build the **test bed** (`testbed/docker-compose.yml`): Postgres (with `wal_level=logical`),
   MongoDB (single-node replica set), Redpanda, NATS (JetStream), Redis (keyspace
   notifications on), Vault (dev mode), Jaeger.
3. Write 2 tiny **demo services** (`order-svc`, `payment-svc`) that use all of the above,
   with switchable **known bugs** (e.g. payment never consumes, wrong schema). This is
   how you test the tool itself.
4. Set up the MCP server skeleton with a `health` tool. Register it in Claude Code / Desktop.
5. Write the pydantic models: `Environment`, `Connection`, `ServiceMap`, `Scenario`, `Step`,
   `Expectation`. Export the JSON Schemas to `schemas/`.
6. Add the `validate_service_map` and `validate_scenario` tools.

**Acceptance:** Claude calls `health`, and validating an invalid scenario returns clear errors.

---

## Phase 1: Spec loader, secrets, step runner (weeks 2–3)

**Goal:** run a chained API scenario with schema validation.

1. **Secrets first:**
   - resolver for `env:NAME`, `vault:path#key`, `file:.env#NAME`
   - a **redaction layer**: every resolved value is registered and masked in logs, errors
     and tool outputs
   - a unit test that fails if any secret value appears in any tool response
2. **OpenAPI loader:** resolve `$ref`s, build an endpoint index (method, path, params,
   request/response schemas, auth). Tools: `load_openapi`, `list_endpoints`, `describe_endpoint`.
3. **Step runner:**
   - async `httpx` client per environment (base URL, timeouts, retries)
   - sandboxed Jinja templating for `{{vars}}`
   - `extract` with JSONPath into the scenario context
   - assertions: status, response schema (precompiled), JSONPath equals/contains, latency limit
   - inject a **`traceparent`** header on every request (prepares for tracing)
4. **Scenario loader:** YAML → validated model, with variables, step dependencies and `teardown` steps.
5. Tools: `run_step` (one step, for debugging) and `run_scenario` (synchronous, a single scenario only).

**Acceptance:** `login → create order → get order` passes against the demo, the schema
mismatch bug is detected, and the redaction test passes.

---

## Phase 2: Run engine and reports (week 4)

**Goal:** the MCP owns execution, and many scenarios run concurrently.

1. **Run model:** `run_id`, suite, env, status, timings, and per-scenario and per-step results
   (stored in SQLite).
2. **Queue abstraction** with an in-process asyncio worker pool first. The interface stays
   the same so it can move to Redis/NATS in Phase 7.
3. Concurrency limits per environment and per service, timeouts at every level, and cancellation.
4. Tools: `start_run(suite, env) → run_id`, `run_status`, `cancel_run`. Send **MCP progress
   notifications** during runs.
5. **Reports:** JSON (for the AI), JUnit XML (for Jenkins), HTML (for people). Expose them as
   **MCP resources** (`report://{run_id}`).
6. **CLI:** `qa-mcp run --suite smoke --env staging --junit out.xml` uses the same engine
   with no AI. Jenkins uses this.

**Acceptance:** 100 scenarios run concurrently through `start_run`, and Jenkins shows the JUnit results.

---

## Phase 3: Watchers and side-effect assertions (weeks 5–7)

**Goal:** arm → act → collect → assert across databases, brokers, cache and logs.

1. **Watcher interface** (`watchers/base.py`):
   ```
   arm(run_ctx) -> Cursor
   collect(cursor, window) -> list[ChangeEvent]
   close()
   ChangeEvent = {source, entity, op, key, before, after, ts, trace_id?, run_id}
   ```
2. **Postgres:** start with an audit-trigger mode (simple). Then add logical replication
   (replication slot + `wal2json`/`pgoutput`). Keep the snapshot/diff fallback.
3. **MongoDB:** change streams with `fullDocument: updateLookup`.
4. **Redis:** keyspace notifications subscriber, plus `XREAD` for streams.
5. **Kafka/Redpanda:**
   - *published:* record end offsets at arm time, then consume from them during collect
   - *consumed:* the consumer group's committed offset has moved past the message (admin API)
   - *DLQ:* the DLQ topics stay empty for this run
6. **NATS JetStream:** stream messages plus the consumer's ack floor and pending count.
7. **Debezium CDC watcher:** parses the Debezium envelope from Kafka. This covers **Oracle**
   (and can replace the Postgres and Mongo watchers later, as one interface for all databases).
8. **Docker:** logs since the step started, with pattern match and no-match rules, plus
   health from `inspect`.
9. **Assertion engine:** match expected changes against collected events
   (op, entity, match fields, count, `within`). Correlate by `trace_id` when present, and
   otherwise by run ID and time window.
10. Arm watchers per scenario only for the sources its expectations need.

**Acceptance:** the purchase scenario asserts rows in 2 databases, Kafka consumption, a
Redis decrement and clean logs. Enabling the "payment never consumes" bug makes the right
assertion fail with evidence.

---

## Phase 4: MVP milestone and analysis tools (week 8)

**Goal:** one real flow end to end, with an AI report. **This is the MVP.**

1. Point qa-mcp at a real flow (ticketing: purchase) using a real service map and scenarios.
2. **Evidence bundles** for each failed step: request, response, expected vs. collected
   events, log excerpts (bounded), trace link.
3. **Failure grouping:** signature = step + assertion type + normalized error (numbers,
   IDs and timestamps removed).
4. Tools: `get_run_summary`, `get_failure_groups`, `get_failure_evidence(group_id)`.
   All of them return **bounded** output, with full data kept in files.
5. **MCP prompts:** `analyze_run`, `triage_failure_group`.
6. If services propagate `traceparent`, fetch the trace from Jaeger and attach it to the evidence.

**Acceptance:** inject a bug, run the suite, and Claude names the failing service and
likely cause in a written report.

---

## Phase 5: Load and performance (weeks 9–10)

1. **k6 generator:** scenario → k6 JS (same steps, extraction and checks). Configure VUs,
   duration, ramp profile and thresholds.
2. Run k6 as a subprocess and parse the summary export (p50/p90/p95/p99, RPS, error rate per endpoint).
3. **Docker stats sampler** during the run. Merge it into the timeline to find the bottleneck container.
4. **Baselines:** store per-endpoint p95 per environment, and fail a run that regresses by more than X%.
5. Tools: `run_load_test`, `get_perf_summary`, `compare_runs`.
6. Guard: load tests are refused for any environment not marked `allow_load: true`.

**Acceptance:** a load test reports latencies and the bottleneck container, and a slowed
demo endpoint is flagged as a regression.

---

## Phase 6: Discovery and git change detection (weeks 11–13)

1. Finalize the **service map schema** (with `repo`, `paths`, `last_analyzed_sha`, `depends_on`, `flows`).
2. **Live introspection tools:** `list_containers`, `list_topics`, `describe_schema`
   (DB tables and columns), `list_vault_paths` (names only).
3. **Repo scan:** `scan_repo` returns the file tree plus grep hits for wiring patterns
   (topics, listeners, Redis keys, env names), as snippets, never whole repos.
4. **AsyncAPI loader** for topics and message schemas, with Kafka message schema validation.
5. **gitwatch:**
   - `git diff -M --name-status last_sha..HEAD` per repo
   - path → service mapping (+ `depends_on` for shared libraries)
   - YAML-configurable classifier rules: skip / auto-handle / needs AI review
   - automatic handlers for OpenAPI, migrations, compose and env-name changes
6. Tools: `get_changes_for_review`, `propose_map_patch` (JSON Patch, validated against the
   schema), and `apply_map_patch` (only after human approval). Then save the new SHA.
7. **Drift check before each run:** the Vault paths, topics, tables and containers in the map
   exist in the target environment.

**Acceptance:** a commit that renames a topic is classified as needing AI review, Claude
proposes a valid patch, it's approved, and the map and SHA update.

---

## Phase 7: Scale and hardening (weeks 14–16)

1. Move the queue to Redis or NATS. Run **workers as separate containers**.
2. Add `uvloop` and `orjson`. Make sure schemas are precompiled. Profile hot paths.
3. **Test data isolation:** per-worker namespaces and prefixes, teardown hooks, and an
   optional Testcontainers mode.
4. **Flakiness tracking:** mark scenarios that flip pass/fail with no SHA change. The
   analysis phase skips or labels them.
5. **Safety:** environment allowlist, production guard, read-only DB users for watchers,
   an audit log of every tool call, rate limits.
6. **Self-observability:** metrics for queue depth, worker utilization, watcher lag and memory.
7. A **24-hour soak test** of qa-mcp itself.

**Acceptance:** 1000+ scenarios across N workers, memory stays flat over 24 hours, and the
nightly Jenkins job runs on its own.

---

## Phase 8: Extensions (ongoing)

- **Schemathesis** integration for property-based API tests
- **Contract tests** (Pact / schema-registry compatibility)
- **Failure injection:** stop or pause containers mid-flow, then verify retries, the DLQ and recovery
- **Security checks** from OpenAPI (missing auth, IDOR, mass assignment), possibly shared with secops
- MySQL binlog watcher, more databases as needed

---

## Phase 9: Dynamic journey testing (weeks 17–19)

Structured `routes` / `on_consume` in the service map, a journey planner, a hop-by-hop evaluator with
payload-to-row checks and strict correlation, a journey timeline in the reports, and a notification-svc
in the test bed. Full guide: [phases/phase-9-journeys.md](phases/phase-9-journeys.md).

## Tools by phase

| Phase | Tools added |
|---|---|
| 0 | `health`, `validate_service_map`, `validate_scenario` |
| 1 | `check_secrets`, `load_openapi`, `list_endpoints`, `describe_endpoint`, `run_step`, `run_scenario` |
| 2 | `start_run`, `run_status`, `cancel_run` + `report://` resources |
| 3 | `arm_watchers`, `collect_changes`, `docker_logs`, `docker_health` |
| 4 | `get_run_summary`, `get_failure_groups`, `get_failure_evidence`, `get_service_map`, `write_report` + prompts |
| 5 | `run_load_test`, `get_perf_summary`, `set_baseline`, `compare_runs` (stats sampling is internal) |
| 6 | `list_containers`, `list_topics`, `describe_schema`, `list_vault_paths`, `scan_repo`, `load_asyncapi`, `get_changes_for_review`, `propose_map_patch`, `apply_map_patch`, `check_drift` |
| 8 | `inject_failure`, `run_schemathesis`, `check_contracts`, `run_security_checks` |
| 9 | `get_journey` (+ `journey: auto` in scenarios) |

## Rules that apply to every phase

- Write integration tests against `testbed/` for every feature, including a known-bug case.
- No tool returns unbounded output. Put a cap and a pointer to the full file on everything.
- No secret value in any output (enforced by the redaction test).
- Update `docs/` as each phase lands.
