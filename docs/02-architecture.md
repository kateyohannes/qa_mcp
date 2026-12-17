# 02 — Architecture

## Principle

The MCP server exposes **deterministic tools**: connect, watch, execute, assert, report.
The AI plans and reasons. Real engines (for example k6) do the heavy lifting.

## Components

```
Claude / AI agent (discovery + analysis)
        │  MCP protocol
        ▼
qa-mcp server
 ├── spec/        OpenAPI/Swagger parser → endpoints, schemas, auth
 ├── runner/      step-by-step scenario executor (variables, chaining)
 ├── watchers/    postgres · oracle · mongo · mysql · kafka/redpanda · nats · redis
 ├── infra/       docker logs · health · stats
 ├── secrets/     vault + .env (secrets never returned to the LLM)
 ├── perf/        k6 / Locust wrapper
 ├── gitwatch/    git diff → service mapping → classification
 └── reports/     JSON · JUnit XML · HTML
```

## Arm → Act → Collect → Assert

The central pattern for functional tests:

1. **Arm**: start watchers on the mapped tables, topics and keys, and record offsets and positions.
2. **Act**: run the API step.
3. **Collect**: gather the events that arrive within a time window, tagged with a test-run ID.
4. **Assert**: compare them to the expected changes in the scenario mapping.

Watchers must be armed **before** the action. Asynchronous consumers need a `within:` window.

## Scenario format (example)

```yaml
scenario: ticket_purchase
env: staging
secrets: { db: vault:kv/ticketing/postgres, api_key: env:API_KEY }
steps:
  - name: login
    call: POST /auth/login
    extract: { token: $.access_token }
  - name: buy
    call: POST /orders
    headers: { Authorization: "Bearer {{token}}" }
    body: { event_id: 42, qty: 2 }
    expect:
      status: 201
      schema: true                       # validate against OpenAPI
      db:
        - { source: pg_main, table: orders, op: INSERT, match: { event_id: 42 } }
        - { source: pg_main, table: seats,  op: UPDATE, count: 2 }
        - { source: mongo_audit, collection: logs, op: insert }
      kafka:
        - { topic: order.created, consumed_by: payment-svc, within: 5s }
      redis:
        - { key: "event:42:available", op: decr }
      logs:
        - { container: order-svc, no_match: "ERROR|panic" }
```

## How the expected results map to features

| Result | How |
|---|---|
| API test | Every endpoint from the spec with valid and invalid inputs. Status codes plus response schema validation. |
| Functionality test | Scenarios with side-effect assertions (DB, Kafka, Redis, logs). |
| Load / performance | `run_load_test` generates a k6 script from a scenario and returns p50/p95/p99, RPS and error rate, merged with Docker stats sampled during the run. |
| Log test result | JSON (for the AI), JUnit XML (for Jenkins), HTML (for humans). |
| Specific testing | Ask in plain language. The AI composes a scenario, which is saved as YAML. |
