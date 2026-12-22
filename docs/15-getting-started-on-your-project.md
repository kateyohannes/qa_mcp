# 15 — Getting started on your own project

From zero to "qa-mcp tests my services end to end, and Claude analyses the result". About half a day for the
first service; each further service is mostly writing its part of the service map.

Where qa-mcp runs matters more than anything else: it opens **direct connections** to your databases and brokers
and calls your APIs. Run it (inside Claude Code) on a machine that can reach all of them: your laptop for a local
Docker stack, a jump host or CI agent inside the network for dev/staging.

```
 Claude Code ──stdio──▶ qa-mcp ──HTTP──▶ your services
 (plans, analyses)      (runs tests) ──▶ Postgres / Mongo / Oracle / MySQL   (mutations)
                                     ──▶ Kafka / NATS / RabbitMQ / Redis      (events, cache)
                                     ──▶ Docker, Vault / .env                 (logs, health, secrets)
```

---

## Step 1 — Install qa-mcp (15 min)

Needs: macOS or Linux, `git`, [`uv`](https://docs.astral.sh/uv/), Claude Code. Optional: Docker (local stacks,
container logs/stats), `k6` (load tests).

```bash
git clone git@github.com:kateyohannes/qa_mcp.git ~/Development/_personal_project/mcp/qa_mcp
cd ~/Development/_personal_project/mcp/qa_mcp
uv sync --all-extras                      # Python 3.12 env with every backend (see below)
uv run pytest tests/unit -q               # expect: all passed
uv run python scripts/mcp_smoke.py        # expect: "46 tools; health ok; readiness: ..."
```

Kafka, Postgres, Redis and Docker support are always installed. Oracle, Mongo, MySQL, RabbitMQ, NATS, Vault
and Schemathesis fuzzing are extras (`oracle`, `mongo`, `mysql`, `rabbitmq`, `nats`, `vault`, `fuzz`). To install
only what your stack uses, run e.g. `uv sync --extra mongo --extra vault` instead. A tool that needs a missing extra
fails with the install command.

To use the same install from any project or Cursor session, install the commands onto your PATH. `uv tool install`
has no `--all-extras` flag; put the extras in the package path:

```bash
uv tool install --editable --force \
  "$HOME/Development/_personal_project/mcp/qa_mcp[fuzz,mongo,mysql,nats,oracle,rabbitmq,vault]"
which qa-mcp    # ~/.local/bin/qa-mcp
```

`--editable` tracks this checkout. Without it, qa-mcp is a wheel and its home (reports, SQLite) is `~/.qa-mcp`.
Re-run the same command after you change dependencies.

## Step 2 — Create a QA folder inside your project (5 min)

qa-mcp keeps its own examples; your config lives **in your project's repo**, reviewed like code:

```
~/Development/ecommerce/qa/
├── service-map.yaml          # services, routes, what each writes / publishes / consumes
├── environments/
│   ├── local.yaml            # docker-compose stack on your laptop
│   └── dev.yaml              # shared dev / staging
├── scenarios/
│   └── place_order.yaml
├── suites/
│   └── smoke.yaml
└── load/                     # optional
    └── checkout_load.yaml
```

Never put secret values here: only references (`env:`, `file:`, `vault:`), see step 4.

## Step 3 — Register qa-mcp in Claude Code (5 min)

After the global install, register the binary. The checkout form is the fallback when `qa-mcp` is not on `PATH`.

```bash
claude mcp add qa-mcp \
  -e QA_MCP_CONFIG_ROOTS="$HOME/Development/ecommerce/qa" \
  -e QA_MCP_LOG_LEVEL=info \
  -- qa-mcp
```

```bash
claude mcp add qa-mcp \
  -e QA_MCP_CONFIG_ROOTS="$HOME/Development/ecommerce/qa" \
  -e QA_MCP_LOG_LEVEL=info \
  -- uv run --all-extras --directory ~/Development/_personal_project/mcp/qa_mcp qa-mcp
```

Cursor: the same server in `~/.cursor/mcp.json` is available in every session. A project's `.cursor/mcp.json` limits it to that project. Set `QA_MCP_CONFIG_ROOTS` to that project's `qa/` folder. `command` is `qa-mcp` after the global install.

```json
{
  "mcpServers": {
    "qa-mcp": {
      "command": "qa-mcp",
      "env": {
        "QA_MCP_CONFIG_ROOTS": "/absolute/path/to/ecommerce/qa",
        "QA_MCP_LOG_LEVEL": "info"
      }
    }
  }
}
```

- Several projects: `QA_MCP_CONFIG_ROOTS="$HOME/Development/ecommerce/qa:$HOME/Development/ticketing/qa"`.
- Vault: also pass `-e VAULT_ADDR=... -e VAULT_TOKEN=...` (or `VAULT_ROLE_ID` / `VAULT_SECRET_ID`).
- Copy the deny rules from qa-mcp's `.claude/settings.json` into your `~/.claude/settings.json`, so the agent can
  never run `qa-mcp-cli approve` / `pending` (approvals stay a human action). `qa-mcp-cli doctor` checks them.

Check: start `claude` in your project, run `/mcp` (qa-mcp connected), then ask *"call qa-mcp readiness"*.

## Step 4 — Describe one environment (30 min)

`qa/environments/local.yaml`:

```yaml
# yaml-language-server: $schema=<path-to-qa_mcp>/schemas/environment.json
name: local
base_urls:                       # one per service you call
  order-svc: http://localhost:8001
  notification-svc: http://localhost:8003
secrets:                         # alias -> reference (never the value)
  pg_password: env:ECOM_PG_PASSWORD
  api_password: file:/Users/you/Development/ecommerce/.env#QA_API_PASSWORD
  kafka_password: vault:secret/ecommerce/kafka#password
connections:
  pg_main:
    kind: postgres
    url: postgresql://shop:{{ secret:pg_password }}@localhost:5432/shop
    options: {slot: qa_mcp_shop} # dedicated, already provisioned wal2json slot
  kafka_main:
    kind: kafka
    url: localhost:9092
  redis_main:
    kind: redis
    url: redis://localhost:6379/0
  docker_local:
    kind: docker
    url: unix:///var/run/docker.sock
is_production: false
allow_load: false                # true only where load tests are welcome
# correlation:                   # only if you do not propagate W3C traceparent (step 6)
```

Then ask Claude: *"check_secrets for local"* (every reference resolves) and *"readiness"*.

### What each dependency needs

| Kind | qa-mcp sees | The system must have |
|---|---|---|
| `postgres` | row INSERT/UPDATE/DELETE | Use a dedicated, operator-provisioned `wal2json` slot (`options.slot`) or `cdc`. The reader acknowledges transactions, so never share a slot with another consumer. Legacy `read_only: false` only reads existing `qa_audit` tables and requires pre-installed capture. `delta`, and a DELETE `match` on a non-key column, need `ALTER TABLE <table> REPLICA IDENTITY FULL` (it adds WAL volume; the table owner decides). No mode installs or removes triggers, drops slots or disconnects other clients. Switching back to read-only disarms cached audit reads; existing database objects remain the operator's responsibility. |
| `cdc` | rows from Debezium topics | a Debezium connector (Postgres `pgoutput`, Oracle LogMiner); `options.topic_prefix`, `trace_column`; for bare table names `default_schema` (MySQL: the database, Oracle: the owner) and `table_case: upper` for Oracle |
| `mongo` | change streams | a replica set (even single-node `--replSet rs0`) |
| `mysql` | binlog rows | `binlog_format=ROW`, a user with replication rights |
| `oracle_poll` | rows from a `qa_cdc` table | dev fallback only; real Oracle: Debezium LogMiner via `cdc` |
| `kafka` | publish + consume (committed offset) | services commit offsets; consumer group = `group` in the map. qa-mcp never creates topics; set `kafka_dlq` to your dead-letter naming |
| `nats` | publish; JetStream ack per durable | JetStream (`-js`); `stream` + durable name in the map |
| `rabbit` | publish (tap queue), ack counts | management plugin for ack checks: `options.management_url` (default `http://<host>:15672`, or `https://<host>:15671` for `amqps://`) |
| `redis` | key events, values, TTL | `notify-keyspace-events KEA` (redis config) |
| `docker` | logs, health, CPU/mem | the Docker socket |

Environment-wide settings (all optional):

| Field | Default | Use |
|---|---|---|
| `kafka_dlq` | `"{topic}.dlq"` | dead-letter topic checked when an expectation has no `dlq:`. Spring Kafka: `"{topic}.DLT"`. `readiness` lists armed topics that don't exist under `topics_not_found` |
| `http_timeout_s`, `http_connect_timeout_s` | `30`, `5` | timeouts for each request a step sends |
| `within_scale` | `1.0` | multiplies every side-effect wait; `2.0` for a slow shared staging |
| `git_repo` | the repo holding the suite | which repo's commit a run records as `git_sha` |
| `service_map` | your QA folder's `service-map.yaml` | the map journeys, failure grouping, load sampling and gitwatch use |

On a Kafka + Oracle + MongoDB + Redis stack, use `cdc` with Debezium LogMiner for Oracle, `mongo` on the replica
set, `kafka` for events, `redis` with keyspace events.

## Step 5 — Build the service map (1–2 h for the first service)

Let Claude draft it, then review:

1. *"scan_repo ~/Development/ecommerce/order-svc"* — finds HTTP routes, producers/consumers, tables.
2. *"load_openapi order-svc http://localhost:8001/openapi.json"* (or a file path).
3. *"discover_auth order-svc local"* — which endpoints need which token.
4. *"propose_journeys for order-svc"* — returns a JSON Patch for `service-map.yaml`.
5. You review it; Claude submits it with `propose_map_patch`; you approve on your terminal
   (`qa-mcp-cli pending`, `qa-mcp-cli approve <id>`); Claude applies it with `apply_map_patch`.

What a finished entry looks like (`qa/service-map.yaml`):

```yaml
schema_version: 2
services:
  order-svc:
    container: order-svc
    db: { source: pg_main, tables: [orders] }
    publishes: [order.created]
    routes:
      "POST /orders":
        writes:
          - source: pg_main
            table: orders
            op: INSERT
            key:   { id: "$.response.id" }                         # finds the row
            check: { qty: "$.request.qty", status: created }        # verifies it
        publishes:
          - topic: order.created                                  # broker: kafka (default) | nats | rabbit
            key:   { id: "$.response.id" }
            check: { qty: "$.request.qty" }
  notification-svc:
    consumes: [order.created]
    on_consume:
      order.created:
        group: notification-svc         # Kafka group / NATS durable / RabbitMQ queue
        within: 15s
        writes:
          - source: pg_main
            table: notifications
            op: INSERT
            key:   { order_id: "$.event.id" }
            check: { channel: in_app }
        publishes:
          - topic: notification.sent
            key: { order_id: "$.event.id" }
```

Expressions: `$.request.*`, `$.response.*`, `$.event.*` (the consumed message), `{{ var }}`, or a literal.
Optional consumers: `optional: true`; conditional: `when: { "$.event.type": in_app }`. Dead letters are checked by
default (`<topic>.dlq` on Kafka; set `dlq:` for others).

Ask *"plan_journey order-svc POST /orders"*: it prints every hop it will check. Fix the map until the plan matches
how you know the system works.

## Step 6 — Correlation (decides how reliable checks are)

Every test request carries a W3C `traceparent`. A row or message is tied to *this* request when the trace id
reaches it:
- Best: services propagate `traceparent` into Kafka/NATS/RabbitMQ headers and write it to a `trace_id` column.
- Own id instead (e.g. `X-Correlation-Id`): set `correlation:` in the environment
  (`request_header`, `message_headers`, `message_fields`, `db_columns`).
- Nothing propagated: checks still work when the map's `key`/`check` identify the row/message (e.g. the new order
  id). Without them an untraced event is rejected (`untraced-rejected`), so parallel tests never match each other's
  data. `strict_correlation: true` accepts traced events only.

## Step 7 — First end-to-end scenario (20 min)

`qa/scenarios/place_order.yaml`:

```yaml
scenario: place_order
tags: [smoke, journey]
vars: { qty: 1 }
steps:
  - name: login
    call: POST /auth/login
    service: order-svc
    body: { username: qa, password: "{{ secret('api_password') }}" }
    extract: { token: $.access_token }
    expect: { status: 200 }
  - name: place_order
    call: POST /orders
    service: order-svc
    headers: { Authorization: "Bearer {{ token }}" }
    body: { qty: "{{ qty }}" }
    extract: { order_id: $.id }
    journey: auto                 # API → orders row → order.created → consumed → notifications row → next hop
    expect:
      status: 201
      schema: true                # response matches the OpenAPI schema
  - name: read_back
    call: GET /orders/{{ order_id }}
    service: order-svc
    headers: { Authorization: "Bearer {{ token }}" }
    expect: { status: 200 }
```

In Claude Code:
1. *"validate this scenario"* → `validate_scenario`
2. *"run_scenario local place_order"* → pass/fail per step, per hop.
3. On failure: *"get_journey for that run, step place_order"* → the first failed hop, the owning service, what was
   expected vs. found. Hops after it show `skipped`.
4. Prove the test can fail: break something on purpose (stop the consumer, change a column) and run again.

Step-level checks are also available without the map: `expect.db`, `kafka`, `nats`, `rabbit`, `redis`, `logs`,
`probe` (polled HTTP or read-only SQL), plus `protocol: ws|sse|tcp` steps.

## Step 8 — Suites, long runs and analysis

`qa/suites/smoke.yaml`:

```yaml
suite: smoke
include: { paths: ["scenarios/**/*.yaml"], tags: [smoke] }
concurrency: 20
timeout_per_scenario: 120s
retry_flaky: 1            # a pass on retry is reported as flaky, not hidden
```

- *"start the smoke suite on local and wait"* → `start_run(wait_seconds=600)` / `wait_for_run`.
- *"analyze the run"* → the `analyze_run` prompt: failure groups, evidence, first failing service, likely cause,
  confidence, next check; `infra` problems listed separately. Saved with `write_report`.
- Reports: `reports/<run_id>/report.html`, `report.junit.xml`, `report.json`.

Result meaning: **passed**; **failed** = something checked is wrong; **error** = nothing shown wrong, qa-mcp could
not check (`infra`: a dependency was down, see `readiness`) — fix and re-run.

## Step 9 — Load and performance (optional)

`allow_load: true` on a non-production environment, `k6` installed, then a `load/<name>.yaml` (profile, thresholds,
`sanity` sample). *"run_load_test checkout_load on dev"* → p95/RPS/error rate per step, consumer lag, bottleneck
container, a post-load journey sample. Approve the first good run as baseline (`set_baseline`, human approval);
later runs report regressions against it.

## Step 10 — CI (nightly regression)

```bash
uv run --directory <qa_mcp> qa-mcp-cli run --suite smoke --env dev \
  --junit out/junit.xml --html out/report.html
# exit 0 passed · 1 failed/cancelled · 2 error (infra) — add --fail-on-error to fail the build on infra too
```

Set `QA_MCP_CONFIG_ROOTS` to the project's `qa/` folder on the agent. Jenkins: `deploy/Jenkinsfile`. Shared results
for several agents: `QA_MCP_DB=postgresql+asyncpg://…/qa_store`.

## Safety

- `is_production: true` → read-only introspection only (`allow_production_reads` adds GET-style checks). No writes,
  no load, no chaos, no trigger installation.
- Approvals (baselines, map patches) happen on your terminal; the agent cannot approve.
- Secrets are resolved at run time and scrubbed from logs, reports and tool output.

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `readiness.ready` false | a check names the store, queue or watcher that is down |
| failures of kind `infra`, run status `error` | qa-mcp could not watch something; the detail names it; re-run when healthy |
| hop `timeout` but the row exists | correlation: the row has no trace and the map has no `key`; add `key` or propagate the trace |
| `untraced-rejected` | same as above |
| Redis checks never match | `notify-keyspace-events` not enabled |
| Mongo watcher fails to start | not a replica set |
| Postgres checks fail on a shared DB | leave `read_only: true` (logical stream) or use `cdc`; do not install triggers there |
| consume hop times out under load | consumer lag; raise `within` or let `sanity_drain` wait |

## First-day checklist

- [ ] `mcp_smoke.py` passes on the machine that will run qa-mcp
- [ ] `qa/` folder in the project repo; registered via `QA_MCP_CONFIG_ROOTS`
- [ ] `check_secrets` and `readiness` green for `local`
- [ ] one service in `service-map.yaml`; `plan_journey` matches reality
- [ ] `place_order` passes, then fails when you break it on purpose
- [ ] `smoke` suite + `analyze_run`
- [ ] nightly `qa-mcp-cli run` in CI
