# Changelog

## Unreleased (end-to-end gap fixes)

- `journey: auto`: one API call is followed hop by hop from the service map (`routes`, `on_consume`), with per-hop timeouts, payload-to-row `check`s, strict correlation, a timeline in the reports, one JUnit case per hop, and the `plan_journey` / `get_journey` tools.
- Test bed: `notification-svc` with `BUG_NOTIF_*` switches. The service map example is schema v2.
- CDC: the watcher uses manual partition assignment and picks up new Debezium topics. The Debezium Postgres connector is registered by `seed.sh` (cdc profile). Oracle LogMiner setup with the `oracle-cdc` profile.
- Side effects: windows honour every `within` (NATS-only and CDC steps no longer stop at 2s). NATS `match` works. DLQ topics are configurable (`dlq:`) and matched by payload. CDC table names match unqualified tables. `strict_correlation` option.
- `apply_map_patch` fails fast for unknown or invalid patch ids.
- Fix: `qa-mcp` entry point (`qa_mcp.server:main`) was missing, so the server could not start from the script.
- Journeys and expectations on NATS (per-durable JetStream acks) and RabbitMQ (tap queue for bodies, routing keys, headers). Dead-letter checks work on every broker.
- Configurable correlation (`Environment.correlation`): extra request header, message headers, payload fields, DB columns. Matches are tagged `trace` or `untraced`.
- Redis expectations: key globs, hash `field`, `value`, `ttl_min`/`ttl_max`, `connection` for multiple instances.
- Journeys: `journey_cap` per step (hops cut off become `still_running`), and `$.row` for checking events against the row just written.
- Claude Code: `wait_for_run` and `start_run(wait_seconds=...)` wait with progress and return the summary. `QA_MCP_CONFIG_ROOTS` loads environments, scenarios, suites, load profiles and service maps from your own folders. `QA_MCP_QUEUE=auto` (new default) falls back to the in-process queue when Redis is down. `.claude/settings.json` ships the approval deny rules.

## 0.2.0

Safety and scale fixes from the 2026-12-17 code audit.

- Unit tests no longer need Redis or the real reports tree.
- Run, group, and service ids cannot escape the reports directory.
- Environments, scenarios, specs, and repo scans load only from named roots.
- Production allows introspection, and GET requests only when `allow_production_reads` is set.
- Baselines, map patches, and chaos need a one-time human approval. The code is shown by the CLI, not by a tool result.
- Engine jobs and `qa-worker` share the Redis stream `qa:jobs`. A run is finalized once.
- Security checks and fuzzing use the environment `security` section and a loaded OpenAPI document.
- Debezium CDC is a `cdc` connection. NATS expectations can require a JetStream consumer ack. `oracle_poll` is the dev fallback.
- Two external workers can share the job stream. A killed worker's job is reclaimed.
- `qa-mcp-cli prune` drops old reports and rotates the audit log.
