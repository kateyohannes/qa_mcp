# 03 — Capabilities: how each integration is built

| # | Capability | Approach |
|---|---|---|
| 1 | DB change detection | **Postgres:** logical replication (`pgoutput` / `wal2json`), or audit-table triggers for a simpler start. **MongoDB:** Change Streams (needs a replica set, which can be a single node). **MySQL:** binlog. **Oracle:** Debezium (LogMiner) → Kafka (see below). **Fallback:** snapshot before and after the step, then diff. Multi-DB = multiple watchers correlated by test-run ID. |
| 2 | Kafka / Redpanda / NATS | Redpanda is Kafka-API compatible, so one client covers both. **Published:** consume from the offset recorded at arm time. **Correctly consumed:** the consumer group's committed offset moved past the message, nothing landed in the DLQ, and the downstream side effect happened (e.g. a DB row exists). **NATS:** JetStream consumer info (ack floor, pending). |
| 3 | Redis | Keyspace notifications (`notify-keyspace-events KEA`). `XREAD` for streams. Avoid `MONITOR` outside dev because it's expensive. |
| 4 | Docker | Docker Engine API: `logs` (filter by `since` + pattern), `inspect` for health status, `stats` for CPU / memory / network. Sample during load tests. |
| 5 | Vault / .env | KV v2 client + `dotenv`. **Rule:** tools resolve secrets internally and only show the LLM references such as `vault:kv/bank/db#password`. Raw credentials never enter the model's context. |
| 6 | OpenAPI / Swagger | `openapi-core` / `prance` (Python) or `@apidevtools/swagger-parser` (TS). Endpoint discovery, request generation, response schema validation. |
| 7 | Step-by-step execution | Scenario engine with variable extraction and chaining (`login → token → create order → id → pay`). Pause, inspect and resume between steps. |

## Oracle change detection

Capturing changes from Oracle directly (LogMiner / XStream) is the hardest part,
whatever the language. The practical route is **Debezium**: it streams Oracle and MongoDB
changes into Kafka topics. Watchers then only consume Kafka, which puts every database
behind one interface.

## Safety

- Use read-only DB users for watchers.
- Keep an environment allowlist, and block load tests against production.
- Never return secret values to the AI.
