# 12 — Does it meet the original requirements? (2026-12-17, branch `e2e-journeys`)

Legend: ✅ built and unit-verified · 🧪 built, integration test written but not yet run on the test bed ·
⚠️ partial · ❌ not built

## Capabilities

| # | Requirement | Status | How |
|---|---|---|---|
| 1 | DB clients (Mongo, Postgres, more); detect mutations across tables and databases, mapped | ✅ 🧪 | Postgres (trigger or logical), MongoDB change streams, MySQL binlog, Oracle (Debezium 🧪 / poll fallback), generic `cdc`. Mapping: `expect.db` per step, or `routes`/`on_consume` in the service map for journeys |
| 2 | Kafka, NATS, Redpanda: published **and correctly consumed**, logged | ✅ ⚠️ | Kafka/Redpanda: the consumer group's committed offset is past the message. NATS: JetStream ack floor. RabbitMQ acks. DLQ check. **JSON payloads only** (no Avro/Protobuf yet) |
| 3 | Redis: monitor changes | ✅ | keyspace notifications, ops normalized (`decr` ↔ `incrby`) |
| 4 | Docker: logs, health, resources per service | ✅ | `docker_logs`, `docker_health`, `docker_stats`, log assertions, stats during load |
| 5 | Vault + `.env`: config and credentials | ✅ | `vault:`, `env:`, `file:` refs. Values are never returned to the AI (redaction + leak test) |
| 6 | OpenAPI / Swagger | ✅ | OAS 3.0/3.1 loading, response schema validation, AsyncAPI for events |
| 7 | Step-by-step endpoint execution | ✅ | chained steps, `extract` → `{{ vars }}`, teardown |

## Expected results

| # | Result | Status | How |
|---|---|---|---|
| 1 | API test | ✅ | status + schema checks, Schemathesis fuzzing, contract diffs, security checks (config-driven) |
| 2 | Functionality test | ✅ 🧪 | side-effect checks + **journeys**: API → DB → event → consumed → consumer DB → next event, hop by hop |
| 3 | Load test | ✅ | k6 generated from scenarios |
| 4 | Performance test | ✅ | p50–p99 per step, baselines, regressions, bottleneck container |
| 5 | Log test results | ✅ | JSON, JUnit (one case per journey hop), HTML timeline, AI analysis report |
| 6 | Specific testing | ✅ | the AI writes or edits scenarios on request, and they are validated before running |

## "Automate it as QA": the loop

| Stage | Automated? | Notes |
|---|---|---|
| Understand the system | ⚠️ AI-assisted | the AI scans repos/specs/DBs/topics and **proposes** map entries. A person approves (by design). Learning from real traces is ❌ |
| Detect what changed | ✅ | git diff → rules → AI reviews only wiring changes |
| Write tests | ⚠️ AI-assisted | per-endpoint API tests and fuzzing are automatic from OpenAPI. Business scenarios are written by the AI on request. Journeys need **no per-hop test code** once the map has `routes`/`on_consume` |
| Run tests | ✅ | MCP/CLI/Jenkins, concurrent, no AI in the loop |
| Analyze and report | ✅ | failure groups + evidence → the AI names the failing service / first failed hop |

## "Check APIs and their dependencies": what a journey covers

| Dependency of an API call | Covered? |
|---|---|
| DB writes (any watched DB: Postgres, Mongo, MySQL, Oracle, CDC) with data checks | ✅ |
| Kafka/Redpanda events published, with payload checks | ✅ |
| Each consumer of those events committed past **that** message | ✅ |
| Consumers' own DB writes and events, recursively | ✅ |
| Cache (Redis) updates **inside a journey** | ❌ (plain `expect.redis` on the step, now with globs, hash fields, values, TTL, instance) |
| NATS / RabbitMQ **inside a journey** | ✅ `broker: nats\|rabbit` (NATS: per-durable JetStream ack; RabbitMQ: tap for bodies + queue-level ack) |
| Dead-lettering on any broker | ✅ Kafka topics, NATS subjects, RabbitMQ exchange/routing key |
| Custom correlation ids (`X-Correlation-Id`, message headers, columns) | ✅ `Environment.correlation`; untraced matches are flagged |
| **Synchronous HTTP calls to other services** (service A → service B over REST) | ❌ only visible through their side effects. Needs trace-based hops (OpenTelemetry) |
| Stores without a watcher (ClickHouse, Elasticsearch, S3/MinIO, any REST/SQL) | ✅ `expect.probe` (polled HTTP or read-only SQL) |
| Several databases on one Postgres server | ✅ `database:` on db checks and journey writes |
| Non-HTTP entry points (WebSocket, SSE, raw TCP such as USSD gateways) | ✅ `protocol: ws\|sse\|tcp` steps |
| Status transitions / eventual API state (`created → paid`) | ❌ (planned, see 11-improvements #6) |
| "Must not happen" checks on error paths | ❌ (planned, see #5) |

## Verdict

- **Yes for the requirements as written:** all 7 capabilities and all 6 expected results exist in code with unit tests.
- **Not yet proven end to end:** the newest pieces (journeys on the test bed, Debezium CDC, external workers) have
  integration tests written but not run. **Run `pytest -m integration` with `--profile cdc` first.**
- **Not yet proven on a real system:** nothing has run against the real ticketing/ecommerce/CBE services. That's
  the Phase 4 human task, and the real acceptance test.
- **To fully cover "APIs and their dependencies":** add journey hops for Redis/NATS/RabbitMQ, HTTP-call hops from
  traces, state transitions, and must-not-happen checks (in that order of value for a typical microservice stack).
