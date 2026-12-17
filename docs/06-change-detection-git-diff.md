# 06 — Change detection with git (not the AI)

**Decision:** use **git** to find what changed. The AI only reviews changes that need
interpretation. Git is exact, fast and free. The AI is only used where it's needed.

## Pipeline

```
git diff (last_analyzed_sha..HEAD)
      │
      ▼
map changed files → services        (rules, no AI)
      │
      ▼
classify each change by type        (rules, no AI)
      │
      ├── irrelevant (README, tests, styling) → skip
      ├── obvious (openapi.yaml changed)      → re-parse directly, no AI
      └── needs reasoning                     → AI reviews only this diff
      │
      ▼
AI proposes service map patch → validate → human approves → save new sha
```

Each service in the service map stores `repo`, `paths` and `last_analyzed_sha`. This works
for a monorepo and for one repo per service.

## Classification rules

| Changed file / pattern | Action |
|---|---|
| `openapi.yaml`, `swagger.json` | Re-parse the spec. Diff endpoints and schemas in code. |
| DB migrations (`*.sql`, Flyway, Liquibase) | Update the table list. Flag the affected watchers. |
| `docker-compose.yml`, k8s manifests | Update containers, ports, health checks. |
| `.env.example`, config files | Detect added or removed env var **names** (never values). |
| Code with topic names, `@KafkaListener`, `producer.send`, Redis key patterns | **Send to the AI**: wiring that needs interpretation. |
| Tests, docs, CSS, lock files | Skip. |

## What goes to the AI

- the diff hunks with surrounding lines
- the current service map entry for that service
- a specific question, e.g. *"Does this change add, remove or rename a Kafka topic, DB
  table, Redis key or endpoint? Return changes to the service map as JSON."*

The output is a **structured patch** that code validates before a human reviews it, not
free-form prose.

## Edge cases

1. **Shared libraries:** a change in `common/kafka-client` affects every service with it in `depends_on`.
2. **Renames:** use `git diff -M`.
3. **Changes outside git** (new Vault paths, topics created by hand, DB changes made outside
   migrations): run a cheap check against live systems before each run and flag map mismatches.
4. **Big diffs** (more than ~2,000 lines per service): send in pieces, or send whole changed files.

## CI flow (Jenkins)

commit → git diff → rules → AI review only when needed → human approves the map update →
test run. Most commits never reach the AI.
