# Phase 6 — Discovery and git change detection (weeks 11–13)

**Goal:** the AI builds and maintains the service map. Git finds what changed, rules handle
the obvious cases, and the AI reviews only diffs that need interpretation. A human approves
every change to the map.

**Done when:** a commit that renames a Kafka topic is classified as needing AI review, Claude
proposes a valid map patch, it's approved, and the map + `last_analyzed_sha` update.

```bash
uv add jsonpatch pyyaml pathspec
```


## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ done.** Code: `discovery/`, `gitwatch/` (classify, review, patch, drift), `spec/asyncapi.py`, `approvals.py`, `src/qa_mcp/defaults/classifier_rules.yaml` (override in `<home>/config/`), `src/qa_mcp/defaults/wiring_patterns.yaml` (override in `<home>/config/`).

Where the code differs: pathspec uses the `gitignore` style. `git fetch` is best-effort. Container drift uses substring match. On the fixture repo, 5 of 6 commits are skipped or auto-handled.

- ✅ B1 fixed (`1b7e45f`): `apply_map_patch(patch_id)` takes no approval arguments. It needs a pending approval completed by `qa-mcp-cli approve <id>` (TTY-only).
  - ✅ Since `070185d`, the approval `code` isn't in tool results. `qa-mcp-cli pending` shows it on a terminal. The gate still needs the Claude Code deny rules for `Bash(qa-mcp-cli approve:*)` and `Bash(qa-mcp-cli pending:*)` (**human setup task**).
  - Minor: `apply_map_patch("nope")` creates an approval request for a patch that doesn't exist. It should return "patch not found" first.
- ✅ B4 fixed: `scan_repo` / `map_path` are restricted to allowlisted names and paths.
- ⬜ Phase 9 extends the service map with structured `routes` / `on_consume` (journeys).

---

## Step 6.1 — Finalize the service map schema

Extend `ServiceMap` / `ServiceEntry` (Phase 0) and version it with `schema_version: 1`.

```yaml
schema_version: 1
repos:
  superapp: { url: git@host:superapp.git, local_path: ~/src/superapp }
services:
  order-svc:
    repo: superapp
    paths: ["services/order/**"]
    last_analyzed_sha: 4f2a9c1
    depends_on: [lib-kafka-client]
    openapi: services/order/openapi.yaml
    asyncapi: services/order/asyncapi.yaml
    container: order-svc
    db: { source: oracle_main, tables: [ORDERS, ORDER_ITEMS] }
    publishes: [order.created]
    consumes: [payment.completed]
    cache: ["order:*"]
    secrets: { db_password: "vault:kv/superapp/order#db_password" }
libraries:
  lib-kafka-client: { repo: superapp, paths: ["libs/kafka-client/**"] }
flows:
  - "order.created → payment-svc → payment.completed → order-svc"
```

`validate_service_map` adds: every topic in `consumes` is published by someone (or marked external),
paths don't overlap between services, and secret values are references (reject anything that
doesn't match `^(env|file|vault):`).

## Step 6.2 — Live introspection tools (read-only, bounded)

| Tool | Source | Returns |
|---|---|---|
| `list_containers(env)` | Docker API | name, image, status, health |
| `list_topics(env, prefix?)` | Kafka admin | topic, partitions, consumer groups |
| `describe_schema(env, source, table?)` | DB catalog (`information_schema` / `ALL_TAB_COLUMNS` / Mongo sample) | tables, columns, types |
| `list_vault_paths(env, prefix)` | Vault `LIST` | **path names only** |

## Step 6.3 — Repo scan

`scan_repo(repo, path_glob?)` → file tree (depth-limited) + **grep hits** for wiring patterns,
returned as `{file, line, snippet (±3 lines)}`, capped at 200 hits.

Default pattern set (`src/qa_mcp/defaults/wiring_patterns.yaml` (override in `<home>/config/`), editable):

```yaml
kafka:   ['@KafkaListener\(', 'topics\s*=', 'producer\.send\(', 'kafkaTemplate\.send\(', 'new ProducerRecord']
redis:   ['redisTemplate\.', 'opsForValue\(', '\.set\(\s*"', 'jedis\.']
http:    ['@(Get|Post|Put|Delete)Mapping', 'RestTemplate', 'WebClient', 'FeignClient']
db:      ['@Table\(', '@Entity', 'CREATE TABLE', 'jdbcTemplate']
env:     ['System\.getenv\(', '\$\{[A-Z_]+\}', 'os\.environ', 'process\.env\.']
```

The AI uses `scan_repo` + specs + introspection to **draft** the first map, then calls
`propose_map_patch` (no direct writes).

## Step 6.4 — AsyncAPI loader

`load_asyncapi(service, source)` → channels (topics), message payload schemas, and publish/subscribe
roles. Validate Kafka message payloads in the Phase 3 watcher against these schemas (a new expectation:
`kafka: [{topic, schema: true}]`). Generate `publishes`/`consumes` suggestions from these specs.

## Step 6.5 — gitwatch: diff → services → classification

`src/qa_mcp/gitwatch/`

1. **Diff** (subprocess git, no AI):
   ```bash
   git -C <repo> fetch --quiet
   git -C <repo> diff -M --name-status <last_sha>..<target_sha>
   ```
2. **Map paths → services** with `pathspec` globs from `services.*.paths` and `libraries.*.paths`.
   A library change → every service whose `depends_on` includes it.
3. **Classify** each file with `src/qa_mcp/defaults/classifier_rules.yaml` (override in `<home>/config/`):
   ```yaml
   - { match: "**/{openapi,swagger}.{yaml,yml,json}", action: auto_openapi }
   - { match: "**/asyncapi.{yaml,yml}",               action: auto_asyncapi }
   - { match: "**/{db/migration,migrations,liquibase}/**", action: auto_migration }
   - { match: "**/{docker-compose*.yml,k8s/**,helm/**}", action: auto_infra }
   - { match: "**/.env.example",                       action: auto_env_names }
   - { match: "**/{test,tests,__tests__}/**",          action: skip }
   - { match: "**/*.{md,css,scss,lock}",               action: skip }
   - { match: "**/*.{java,kt,py,go,ts,js}", grep: wiring_patterns, action: ai_review }
   - { match: "**/*.{java,kt,py,go,ts,js}",            action: skip }   # code without wiring changes
   ```
   For code files, look for wiring patterns **in the diff hunks only** (added or removed lines).
4. **Auto handlers:**
   - OpenAPI: load the old and new versions (`git show sha:path`) → endpoint diff (added, removed, changed schemas)
   - migrations: parse `CREATE/ALTER/DROP TABLE` → table list changes
   - infra: container names, ports, healthchecks
   - env names: added or removed variable **names**
5. **Output** `ChangeSet {service, sha_range, auto_changes[], ai_review_items[{file, hunks}], skipped: n}`.

## Step 6.6 — AI review and the patch workflow

Tools:
- `get_changes_for_review(service | all)` → the ChangeSet; hunks are capped (±20 lines context, ≤ 2,000 lines per service,
  otherwise it's split into pages)
- `propose_map_patch(service, json_patch, rationale)` → validated against the schema + map rules,
  stored as `pending/<id>.json`, and returns a human-readable diff of the map. **Doesn't apply it.**
- `apply_map_patch(patch_id, approval_id)` → applies **only with a human approval** (see below), sets `last_analyzed_sha`, and commits the map file
  (`git commit -m "service-map: <service> <sha_range>"`).

Approval happens outside the AI: in chat, the human says "approve patch X", and the call needs
a **human approval created outside the AI**: MCP elicitation to the user, or `qa-mcp-cli approve <id>` (interactive, TTY-only), stored as a single-use, expiring record. Tools never take `approved_by`/`confirm` arguments (blocker B1). In Claude Code, add a deny rule for `Bash(qa-mcp-cli approve:*)`. In CI, this becomes a PR that a human merges.

## Step 6.7 — Drift check (before each run)

`check_drift(env)`: for every map entry, check that the container exists, the topics exist,
the tables exist and the Vault paths exist. Returns mismatches. `start_run` calls it and adds
warnings to the run (or fails the run if `strict_drift: true`).

---

## Testing

Use a **temporary git repo fixture** (`tests/fixtures/repo_factory.py` builds commits programmatically).

| Commit in fixture repo | Expected classification |
|---|---|
| edit README | skip |
| add endpoint to openapi.yaml | auto_openapi with 1 added endpoint |
| new Flyway migration adding a table | auto_migration with +1 table |
| rename topic string in `@KafkaListener` | ai_review, hunk includes the old and new topic |
| change in libs/kafka-client | affects every dependent service |
| move file (rename) | treated as a rename, not delete + add |

Also:
- a patch that breaks the schema (e.g. a raw secret value) → rejected by `propose_map_patch`
- `apply_map_patch` without approval → refused
- drift check: delete a topic in the test bed → reported

## Confirm (checklist)

- [ ] The AI drafts a service map for the test bed from scan + specs + introspection, and you approve it
- [ ] The classification table above passes in tests
- [ ] Topic-rename flow end to end: diff → ai_review → Claude proposes the patch → approve → map + SHA updated + committed
- [ ] On a typical commit to a real repo, most files are skipped or auto-handled (record the ratio)
- [ ] Drift check runs before `start_run` and reports mismatches
- [ ] Commit: `phase-6: discovery and gitwatch`
