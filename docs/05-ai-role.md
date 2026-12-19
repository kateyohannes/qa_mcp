# 05 — AI role: Discover → Execute → Analyze

The AI works **before** and **after** a run. The MCP owns everything in between.
It's an agent that uses the MCP: it doesn't drive the whole process.

## ① Discover (AI)

The AI reads repos, OpenAPI specs, docker-compose / k8s manifests, Kafka producer and
consumer code, DB models and env templates. It produces a **service map**, a versioned
file the MCP uses for every run.

```yaml
services:
  order-svc:
    repo: git@.../order-svc.git
    paths: [src/, openapi.yaml, docker-compose.yml]
    last_analyzed_sha: 4f2a9c1
    depends_on: [common-kafka-client]
    openapi: ./order/openapi.yaml
    container: order-svc
    db: { source: oracle_main, tables: [orders, order_items] }
    publishes: [order.created]
    consumes: [payment.completed]
    cache: ["order:*"]
    secrets:
      db_password: vault:kv/superapp/order#db_password
      api_key: env:ORDER_API_KEY
flows:
  - order.created → payment-svc → payment.completed → order-svc
```

Rules:
- **Credentials:** the AI writes **references**, never values. The MCP resolves them at run time.
- **Human review:** the map is reviewed once, then committed. After that, updates are
  driven by git diffs (see [06](06-change-detection-git-diff.md)).

## ② Execute (MCP only)

The AI (or Jenkins) calls `start_run(suite, env)` → gets back a `run_id`, and that's all.
The MCP runs the scenarios on its workers, arms the watchers, runs k6 and samples Docker
stats. No LLM is involved, so runs are fast, repeatable and cheap.
Baselines, map patches, and chaos wait for a person. `qa-mcp-cli pending` shows the code, and `qa-mcp-cli approve` checks it. Tool results do not include the code.

## ③ Analyze (AI)

The MCP prepares the evidence, not raw data:
- failures **grouped by type** (e.g. "47 failures: `order.created` published but not
  consumed by payment-svc")
- per group: request/response, expected vs. actual DB changes, matching container logs
  in that time window, resource stats
- performance: p95 by endpoint, error rates, slowest service

The AI traces each failure across services using the service map's `flows`, suggests
likely root causes and writes the report. It can suggest new scenarios, which go back
into ② as YAML files that a human approves.

## MCP tools by phase

| Phase | Tools |
|---|---|
| Discover | `scan_repo`, `load_openapi`, `list_containers`, `list_topics`, `describe_schema`, `save_service_map`, `validate_service_map` |
| Execute | `start_run`, `run_status`, `cancel_run` |
| Analyze | `get_run_summary`, `get_failure_groups`, `get_failure_evidence`, `get_perf_summary`, `compare_runs`, `write_report` |

`compare_runs` ("what got worse since yesterday?") is worth building early.
