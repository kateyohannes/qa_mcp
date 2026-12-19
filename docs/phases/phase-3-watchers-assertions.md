# Phase 3 — Watchers and side-effect assertions (weeks 5–7)

**Goal:** check what actually happened behind an API call, across databases, brokers, the
cache and logs, using **arm → act → collect → assert**.

**Done when:** the purchase scenario asserts rows in 2 databases, Kafka consumption, a Redis
decrement and clean logs, and each relevant bug switch makes exactly the right assertion fail.

```bash
uv add "psycopg[binary]" psycopg2-binary motor aiokafka nats-py "redis>=5" aiodocker oracledb
```

`psycopg` (v3) is for normal queries. **Logical replication streaming needs `psycopg2`**
(`LogicalReplicationConnection`) because psycopg 3 doesn't implement the replication protocol.
Run the psycopg2 stream in a dedicated thread that feeds an asyncio queue.


## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ done, with gaps.** Code: `watchers/` (postgres, mongo, kafka, nats, redis, mysql, oracle, rabbit, debezium, hub, ring), `runner/side_effects.py`, `infra/docker.py`.

Where the code differs from this guide (the code is correct):
- PyPI name is **`oracledb`** (not `python-oracledb`).
- Postgres: the hub uses the **audit-trigger** `PostgresWatcher` (`qa_audit`, triggers installed only when the connection isn't `read_only`). `LogicalPostgresWatcher` (wal2json) exists but isn't wired into the hub, and wal2json also needs `output_plugin_libraries=wal2json`.
- Redis 7 emits **`incrby`** for `DECRBY`. `watchers/redis.py` maps `op: decr` to `decr`, `decrby` or `incrby`.
- `seats UPDATE count: 2` also matches one event whose numeric delta is 2.
- aiokafka 0.15 `describe_consumer_groups` → members are on `response.groups[0]`.

Open (see [fix prompt](../prompts/fix-code-audit-blockers.md) and [Phase 9](phase-9-journeys.md)):
- ✅ **B6 (code complete, 2026-12-17 end-to-end fix; integration not yet run)**: the CDC watcher now uses manual assignment (no shared group), picks up topics on every arm and new Debezium topics from offset 0, and uses end-offset floors. `seed.sh` registers the Debezium Postgres connector (`testbed/debezium/`) when the `cdc` profile runs. `tests/integration/test_cdc.py` asserts a scenario through `pg_cdc`. Oracle: `oracle-cdc` profile (`connect-oracle` with ojdbc), `testbed/oracle/setup-logminer.sh`, opt-in `tests/integration/test_cdc_oracle.py`. Previous note: a `cdc` connection reads Debezium envelopes from Kafka. NATS expectations with `stream` and `consumed_by` use JetStream `consumer_info`. `oracle_poll` remains the trigger-table fallback and `validate_service_map` warns when it is used. Debezium Connect is the `cdc` compose profile. The Oracle image stays in the default test bed; there is no separate `oracle` profile and no `@pytest.mark.oracle` purchase test yet. **Not yet proven end to end:** no Debezium connector is registered by `seed.sh`, and no integration test asserts a DB change through a `cdc` connection (only `CdcWatcher` unit tests exist). No Oracle Debezium connector config exists yet.
- ⬜ Correlation: `_narrow()` falls back to untraced events, which can give false passes under concurrency (Phase 9 fixes this for journeys)
- ⬜ Multi-hop journeys must be written by hand (Phase 9)

---

## Step 3.1 — Watcher interface and event model

`src/qa_mcp/watchers/base.py`

```python
class ChangeEvent(BaseModel):
    source: str            # connection name, e.g. "pg_main"
    kind: Literal["db", "kafka", "nats", "redis", "log"]
    entity: str            # table / collection / topic / key / container
    op: str                # INSERT|UPDATE|DELETE|insert|publish|consume|set|decr|del|log
    key: str | None = None
    before: dict | None = None
    after: dict | None = None
    ts: datetime
    trace_id: str | None = None
    raw: dict | None = None  # trimmed

class Cursor(BaseModel):
    watcher: str; position: dict    # lsn / resume token / offsets / timestamp

class Watcher(Protocol):
    name: str
    async def start(self) -> None: ...               # long-lived connection
    async def arm(self, entities: list[str]) -> Cursor: ...
    async def collect(self, cursor: Cursor, until: datetime) -> list[ChangeEvent]: ...
    async def close(self) -> None: ...
```

**Design rule:** watchers stay running and keep a bounded **ring buffer** of recent events per
entity (e.g. the last 10k or 5 minutes). `arm` records a position, and `collect` returns the
events after that position. This avoids opening a connection for every scenario, which matters
when 1000+ scenarios run.

## Step 3.2 — Postgres watcher

**Mode A, audit triggers (start here, simplest):**
```sql
CREATE TABLE qa_audit(id bigserial, tbl text, op text, row_before jsonb, row_after jsonb, ts timestamptz default now());
-- a generic trigger function that writes a row for each INSERT/UPDATE/DELETE, attached to the mapped tables
```
`arm` → `SELECT max(id)`, and `collect` → `SELECT ... WHERE id > :cursor`. This needs DDL
rights, so use it in the test bed or dev environments only.

**Mode B, logical replication (no schema changes):**
```sql
SELECT pg_create_logical_replication_slot('qa_mcp', 'wal2json');  -- or pgoutput
```
Stream with psycopg2's `LogicalReplicationConnection` (`cur.start_replication(slot_name='qa_mcp', decode=True, options={'format-version': '2'})`).
wal2json format v2 sends one JSON per row change (`action` I/U/D, `table`, `columns`) → `ChangeEvent`.
The test bed image includes wal2json (Phase 0), and it also needs `output_plugin_libraries=wal2json`. For real databases, check that the plugin is installed or use `pgoutput` + a parser.
Track the LSN as the cursor, and confirm the flush position periodically so WAL doesn't build up.
**Always drop the slot on shutdown**, and add a startup check for orphaned `qa_mcp*` slots
(a forgotten slot fills the database server's disk).

**Mode C, snapshot diff (fallback):** `SELECT` the matching rows before and after → diff.

## Step 3.3 — MongoDB watcher

```python
stream = db.watch(
    [{"$match": {"ns.coll": {"$in": collections}}}],
    full_document="updateLookup")
```
Cursor = the resume token. Map `operationType` → op, and `fullDocument` → after.

## Step 3.4 — Kafka / Redpanda watcher

One long-lived `AIOKafkaConsumer` per cluster with **its own group id** (`qa-mcp-<instance>`),
manually assigned to the watched topics, so it never interferes with real consumers.

- **arm:** record the end offset of every watched topic-partition
- **published:** events with offset ≥ the armed offset that match the filter (`match` on the JSON
  payload, or the `traceparent` header → trace_id)
- **consumed by group X:** using the admin client:
  ```python
  committed = await admin.list_consumer_group_offsets(group_id)
  consumed = committed[TopicPartition(topic, p)].offset > message.offset
  ```
  Poll until consumed or the `within` window runs out.
- **DLQ:** no matching message in `<topic>.dlq` / configured DLQ topics during the window

## Step 3.5 — NATS JetStream watcher

- published: an ephemeral ordered consumer on the stream, starting at the sequence recorded at arm time
- consumed: `js.consumer_info(stream, durable)` → `ack_floor.stream_seq >= msg.seq` and the right `num_pending`

## Step 3.6 — Redis watcher

```python
await pubsub.psubscribe("__keyevent@0__:*")   # message channel = event (set, decrby, del...), data = key
```
Match on the key glob + op. **Normalize op names:** Redis 7 reports `DECR`/`DECRBY` as **`incrby`** (DECRBY is implemented as INCRBY), `INCR`/`INCRBY` as
`incrby`, `SETEX` as `set` + `expire`. So `op: decr` in a scenario must match the `incrby` event (check the sign of the value change). Keep a mapping table
in `watchers/redis.py`. For a value check, read the key after the event arrives
(`GET`, `HGETALL`). For streams, use `XREAD` from the ID recorded at arm time.

## Step 3.7 — Debezium CDC watcher (Oracle, and others)

Debezium runs as a Kafka Connect connector. Example Oracle connector (dev):

```json
{ "name": "oracle-qa",
  "config": {
    "connector.class": "io.debezium.connector.oracle.OracleConnector",
    "database.hostname": "oracle", "database.port": "1521",
    "database.user": "${file:/secrets/oracle.properties:user}",
    "database.password": "${file:/secrets/oracle.properties:password}",
    "database.dbname": "ORCLCDB", "topic.prefix": "cdc",
    "table.include.list": "APP.ORDERS,APP.PAYMENTS",
    "log.mining.strategy": "online_catalog",
    "schema.history.internal.kafka.topic": "cdc.schema-history",
    "schema.history.internal.kafka.bootstrap.servers": "redpanda:9092" } }
```

The watcher consumes `cdc.APP.ORDERS` and maps the Debezium envelope: `op` c/u/d/r → INSERT/UPDATE/DELETE/READ,
`before`/`after`, and `source.ts_ms` → ts. The same watcher works for Debezium Postgres/Mongo connectors.
(Oracle needs archivelog mode + supplemental logging, and the Oracle JDBC driver (`ojdbc11.jar`) must be added to the
Kafka Connect image, because Debezium doesn't ship it. For a CDB/PDB setup, also set `database.pdb.name`. Do this with your DBA on a
non-production instance.)

## Step 3.8 — Docker log and health watcher

`src/qa_mcp/infra/docker.py` with `aiodocker`:
- logs: `container.log(stdout=True, stderr=True, since=int(step_start_ts), timestamps=True)` (`since` is a Unix timestamp in seconds,
  so trim lines older than the exact step start on the client side)
- qa-mcp needs access to the Docker socket (`/var/run/docker.sock`) or a remote Docker host over TLS. Treat this as
  root-level access and use it only on test environments
- events: `kind="log"`, entity = container, after = `{"line": ...}` (lines truncated to 500 chars, at most 1,000 per step)
- health: `container.show()["State"]["Health"]["Status"]`
- tools: `docker_logs(container, since, pattern?, limit=200)`, `docker_health(container)`

## Step 3.9 — Assertion engine

`src/qa_mcp/runner/side_effects.py`

For each step that has side-effect expectations:
1. **arm** only the watchers and entities this step needs
2. run the HTTP call (Phase 1)
3. **collect** until `max(within)` runs out, **or until all expectations are met early** (poll every 100ms)
4. **match**:
   - narrow the candidates by trace_id when the event has one, otherwise by run/scenario tag fields, otherwise by time window
   - `match` fields: equality or `{{var}}` templates (e.g. `event_id: "{{event_id}}"`)
   - `count`: exact number of matching events
   - `no_match` (logs): fails if any line matches
5. report each expectation as `{expectation, met: bool, matched: [...ids], near_misses: [...]}`,
   where *near misses* are events on the same entity that didn't match. Phase 4 analysis needs these.

**Correlation tip:** have the demo services (and later the real ones) copy the `traceparent`
into DB rows (a `trace_id` column), Kafka headers and log lines. Matching then becomes exact.

## Step 3.10 — Debug tools

- `arm_watchers(env, spec)` → cursor id
- `collect_changes(cursor_id, wait_seconds)` → events, capped at 100, grouped by entity

These are for writing and debugging scenarios. Normal runs use the engine path.

---

## Testing

**Unit:** matcher logic using fixture events (exact match, count, near misses, no_match, templates).
Debezium envelope parsing. Kafka consumed logic with fake offsets.

**Integration: the bug matrix (the main proof of this phase)**

| Bug switch | Expected failing expectation | Everything else |
|---|---|---|
| none | — | all pass |
| `BUG_NO_REDIS_DECR=1` | `redis: event:{id}:available decr` | pass |
| `BUG_PAYMENT_NO_CONSUME=1` | `kafka: order.created consumed_by payment-svc`, `db: payments INSERT` | pass |
| `BUG_DLQ=1` | DLQ check on `order.created` | — |
| `BUG_ERROR_LOG=1` | `logs: order-svc no_match ERROR` | pass |

`tests/integration/test_bug_matrix.py` is parametrized over the table. It flips each switch,
runs the scenario, and asserts that **exactly** the expected expectations fail (no false positives).

**Resource checks:** after the suite, no `qa_mcp` replication slots remain, the Kafka consumer
group for qa-mcp is closed, and the ring buffers stay within their limits.

## Confirm (checklist)

- [ ] The bug matrix test passes for every row
- [ ] 100 concurrent purchase scenarios: no cross-matched events (each scenario matches only its own)
- [ ] Postgres shows no leftover replication slot after shutdown
- [ ] In Claude: "run purchase with payment-svc broken" → the failure names the unconsumed topic and the missing payments row
- [ ] Leak test extended to the new tools (connection URLs with passwords are scrubbed)
- [ ] Commit: `phase-3: watchers and side-effect assertions`
