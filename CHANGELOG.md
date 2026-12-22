# Changelog

## Unreleased — safety and evidence fixes (2026-12-22)

- **Production guard covers HTTP probes.** A scenario of `GET` steps with a `DELETE`/`POST` probe counted as
  read-only and was allowed on production with `allow_production_reads`. Only `GET`/`HEAD` probes are reads now;
  a `POST` search probe is refused on production.
- **Missing old row values are "not verified".** Postgres logical decoding sends only the primary key of the old
  row unless the table has `REPLICA IDENTITY FULL`, so a correct `delta` was reported as a failure and "no such
  DELETE" (`count: 0` with a non-key `match`) could pass wrongly. Both now name the columns and the SQL to run.
  The testbed sets it on `seats`; this was the nightly integration failure.
- **Approvals are found from any terminal.** With `QA_MCP_CONFIG_ROOTS` the server's store is per project, and
  `qa-mcp-cli pending`/`approve` looked in another one. They now search every project store under the qa-mcp home.
- **Fix:** a spec loaded from `127.0.0.1` was "not loaded" for an environment using `localhost` (and vice versa).
- Example scenarios read logins from the git-ignored `.env` through `secrets:` instead of literals.

## Unreleased — gap fixes after the first full integration run

- **Hard-coded values that broke real projects** (all configurable now, defaults unchanged):
  - **Home directory:** `project_root()` assumed a source checkout, so an installed wheel put reports and the
    store inside the venv. Now `QA_MCP_HOME`, else the checkout, else `~/.qa-mcp`. The classifier and wiring rules
    ship inside the package (`qa_mcp/defaults/`; override in `<home>/config/`).
  - **Service map:** `get_service_map`, failure grouping, load-test container sampling, discovery and the gitwatch
    tools read the bundled demo map. They now use the same map as journeys: the environment's `service_map`, else
    your QA folder's `service-map.yaml`, else the example. Relative `repos.*.local_path` are relative to the map.
  - **Kafka topics are never created:** the watcher subscribed to `<topic>.dlq` for every topic, and aiokafka
    asks the broker to auto-create subscribed topics, so qa-mcp created topics in the system under test. It now
    subscribes only to existing topics, picks up a topic that appears later from its first offset, and adds no
    implicit dead-letter topic. `readiness` lists armed topics that don't exist (`topics_not_found`).
  - **Dead-letter naming:** `Environment.kafka_dlq` (default `"{topic}.dlq"`; Spring Kafka uses `"{topic}.DLT"`).
  - **RabbitMQ management API:** was always `http://<host>:15672` (plain-text credentials, no TLS). Now
    `options.management_url`, else `https://<host>:15671` for `amqps://`; vhost and queue names are URL-encoded.
  - **Run `git_sha`** recorded qa-mcp's own commit. It is now the commit of the repo holding the suite (your QA
    folder's project), or `Environment.git_repo`.
  - **Timeouts:** `Environment.http_timeout_s` / `http_connect_timeout_s` (30 / 5) and `within_scale`, which
    multiplies every side-effect wait.
  - **CDC topic naming:** connection options `default_schema` and `table_case` (MySQL/Oracle Debezium topics);
    MySQL change events are named `<db>.<table>`.
- **Fix: Debezium CDC never saw events.** aiokafka's `consumer.topics()` does not update the client's metadata
  cache, so `partitions_for_topic()` right after it returned None for an existing `cdc.*` topic; the watcher then
  assigned nothing and never retried. Topics and partitions now come from one metadata fetch
  (`watchers/kafka_meta.py`), and a topic listed without partitions waits for the refresh. Same fix in
  `list_topics`, which reported 0 partitions. `tests/integration/test_cdc.py` passes.
- **Fix: `prune` with the Postgres run store** could delete baseline and in-progress runs, because their ids were
  read from SQLite only. Postgres is read too, and when the store can't be read nothing is deleted (`skipped`).
- **Report retention runs automatically** at server start (30 days beyond the newest 200 runs by default;
  `QA_MCP_RETENTION_DAYS`, `QA_MCP_RETENTION_KEEP_LAST`, `QA_MCP_RETENTION=off`).
- **Approval guard check:** `readiness` adds `approval_guard`, and the new `qa-mcp-cli doctor` exits 1, when no
  Claude Code deny rule blocks `qa-mcp-cli approve` / `pending`. `ready` is unchanged by it.
- **Optional backends:** Oracle, Mongo, MySQL, RabbitMQ, NATS, Vault and Schemathesis moved to extras
  (`oracle`, `mongo`, `mysql`, `rabbitmq`, `nats`, `vault`, `fuzz`, `all`). A missing one fails with the install
  command. **Install with `--all-extras` to keep the previous behaviour**; CI, the Docker image (`EXTRAS` build
  arg) and the README do. The CI MCP smoke test now runs on the base install.
- **HTTP transport:** `QA_MCP_TRANSPORT=http` serves MCP over streamable HTTP at `/mcp`, on 127.0.0.1:8765 by
  default, and requires `Authorization: Bearer $QA_MCP_HTTP_TOKEN` (24+ characters; refuses to start otherwise).
  stdio stays the default.
- Fix: stopping a server that never ran anything logged `no such table: runs`.
- `scripts/mcp_smoke.py` passes mypy strict.

## 0.3.0 — production readiness (2026-12-18)

Nothing removed or renamed: every config, tool and output field from 0.2.0 keeps working.
See docs/14-production-readiness.md.

- **No false failures from qa-mcp itself.** New failure kind `infra`: a check that could not be made (watcher
  disconnected during the window, event buffer overflowed, collect error, unreadable consumer offsets, dependency
  unreachable at arm time) is `infra`, not `effect`. Runs whose only failures are `infra` end as `error`; run
  snapshots add an `infra` count; JUnit writes `<error>` instead of `<failure>`; the HTML timeline shows ⚠️; the
  `analyze_run` prompt lists them as environment problems.
- **Watchers recover by themselves.** Kafka, CDC, Mongo, Redis, Oracle poll, MySQL binlog and Postgres logical
  watchers run under a supervisor with backoff and a liveness probe every `QA_MCP_WATCHER_PROBE_S` (5s). Kafka/CDC
  resume from tracked offsets, Mongo from its resume token, binlog from its position, Oracle from its last id
  (no gap); Redis keyspace, NATS core and the RabbitMQ tap record a gap. NATS pings every 5s.
- Kafka: a re-arm with more topics no longer skips messages published during the rebuild (offset seek).
- Event buffers report overflow; size `QA_MCP_RING_SIZE` (default 20000), payloads above
  `QA_MCP_MAX_EVENT_BYTES` (1 MiB) keep their top-level fields and are marked `_truncated`.
- Errors that were swallowed are now reported: Kafka committed-offset reads, NATS `consumer_info`, CDC topic
  refresh, Mongo change-stream errors (a dead stream used to look idle forever).
- `health` adds `uptime_s`, `watchers`, `degraded` (status/version unchanged). New `readiness` tool: store, queue,
  worker pool and every watcher; `ready: false` while any is down.
- Logging: structlog and standard-library logs, scrubbed, to stderr; `QA_MCP_LOG_LEVEL`, `QA_MCP_LOG_FORMAT=json`;
  run/scenario lifecycle events.
- Shutdown and recovery: SIGTERM stops the server cleanly and finishes its runs as `error` ("aborted: …"); on start,
  runs whose owner process died are finished the same way. `qa-worker` drains for `QA_MCP_SHUTDOWN_GRACE_S` (60s);
  an interrupted job is no longer acked (it used to be lost) and another worker reclaims it; a failing job no
  longer stops the worker.
- `QA_MCP_MAX_CONCURRENT_RUNS` (default 20).
- Postgres run store fixed (`QA_MCP_DB=postgresql+asyncpg://…`): timestamps are `TIMESTAMPTZ` (aware values were
  refused), finishing a run is one conditional UPDATE (safe across processes). testbed seeds a `qa_store` database.
- Evidence grouping derives the entity from the expectation (no built-in demo names).
- CI (`.github/workflows/ci.yml`): ruff, mypy, schema check, unit tests, `pip-audit`, an MCP stdio smoke test
  (`scripts/mcp_smoke.py`); nightly/manual testbed integration; tag `v*` releases wheel, SBOM and a GHCR image.
- Docker image: `.dockerignore` (no `.env`, reports or `.git` in the image), multi-stage, non-root user, JSON logs.

## Unreleased before 0.3.0 (end-to-end gap fixes)

- Fix (first integration run): the Kafka watcher now keeps every topic armed so far. Before, a second arm in the same step (plain kafka expectations after a journey) rebuilt the consumer with only the new topics, so journey hops such as `notification.sent` timed out.
- Fix: the post-load sanity sample first waits for the flow's Kafka consumer groups to drain (`LoadTest.sanity_drain`, default 60s). Undrained lag fails the sample with the lag figures instead of a misleading hop timeout. `consumer_lag` now lists every Kafka `on_consume` group from the service map, not a hard-coded payment-svc.
- Fix (testbed): Postgres allows `pgoutput` next to `wal2json` (`output_plugin_libraries=wal2json,pgoutput`), so the Debezium connector can create its slot. `register.sh` restarts failed connector tasks.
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
- WebSocket, SSE and TCP steps (`protocol`, `send`, `receive`).
- `expect.probe`: polled HTTP or read-only SQL checks for stores without a watcher (ClickHouse, Elasticsearch, S3/MinIO, any REST API); new `http` connection kind.
- `database:` on db expectations and journey writes: several databases on one Postgres server.
- `discover_auth` and `propose_journeys` tools. Fix: security checks now cover endpoints that inherit document-level `security`.
- Load tests: the post-load sample follows journeys (`sanity_journey`) with per-hop stats. Latency regressions are attributed (knock-on steps are no longer flagged).
- `QA_MCP_EXECUTION=spawn`: the server starts its own `qa-worker` processes (Redis required, falls back in-process).
- Dead letters by default: JetStream max-deliveries/terminated advisories on NATS, the queue's dead-letter exchange on RabbitMQ.
- Untraced events are accepted only with `match` fields (`correlation: untraced-rejected` otherwise).
- Fuzzing and security checks fetch the OpenAPI themselves; security checks run without a `security` section (auth header derived from the spec). `capture_code` reads one-time codes from test mail/SMS catchers.
- `journey_cap: auto` (default) sizes the cap from the plan; journey depth up to 50.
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
