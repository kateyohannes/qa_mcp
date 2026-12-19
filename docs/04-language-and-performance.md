# 04 — Language & performance

**Question:** with AI added, and running as a long-running service (1000+ scenarios,
multiple test suites), does using Python hurt performance?

**Answer:** not if Python only does the work it is good at. The workload is mostly
waiting on the network (HTTP, DB, Kafka, Docker), and `asyncio` handles thousands of
concurrent waits. Python only slows down with heavy CPU work in one process.

## Where Python is fine

| Work | Why |
|---|---|
| Running 1000+ scenarios | Network-bound. `asyncio` + `httpx`/`aiohttp` keep hundreds of requests in flight. |
| DB / broker / cache watchers | Network-bound. `aiokafka`, `redis.asyncio`, `motor`, `asyncpg`, `python-oracledb`. |
| Docker, Vault | Network-bound, low volume. |
| MCP server + AI orchestration | Light. Waiting on the LLM dominates. |

## Where Python will slow you down

1. **Load generation:** use **k6** (Go). Python only builds the script, starts it and parses the summary.
2. **CPU-heavy validation in one process** (large JSON schema validation, big snapshot diffs,
   regex over huge logs) hits the GIL. Spread it across **processes**, not threads.
3. **Memory in a long-running process:** unbounded event buffers and result lists. Stream
   results to disk or a database.

## Scaling model

```
MCP server (thin, async)  ──►  job queue (Redis / NATS)
                                    │
                    ┌───────────────┼───────────────┐
                 worker 1        worker 2        worker N    ← processes / containers
               (asyncio loop)  (asyncio loop)  (asyncio loop)
                    │
              results → Postgres / files → reports (JUnit for Jenkins, HTML, JSON)
```

- The MCP server only accepts jobs and returns summaries. It never runs 1000 scenarios inline.
- Workers split scenarios by process or container, and run them concurrently inside each one
  with async. Scale by adding workers, which gets around the GIL.
- Cheap speedups: `uvloop`, `orjson`, `fastjsonschema` (compile schemas once).
- The AI analyzes **aggregated** results after the run.

## When Go is worth it

Choose Go for a single deployable binary, very high in-process concurrency, or heavy
in-process CPU work. Otherwise Python + worker model + k6 is recommended: faster to build,
with better AI and data libraries.

**Decision (recommended):** Python MCP server + async workers, k6 for load, Debezium for Oracle CDC.
