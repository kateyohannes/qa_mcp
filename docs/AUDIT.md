# Audit log

## 2026-12-17: full documentation audit

Scope: README, docs 01–09, all 9 phase guides. Checked: technical accuracy, consistency
between docs, internal links, code-block structure.

**Result:** structure, links and code blocks OK. 13 technical issues found and fixed.

| # | File | Issue | Fix |
|---|---|---|---|
| 1 | phase-3, 09 | psycopg 3 does **not** support the logical replication protocol | psycopg2 `LogicalReplicationConnection` for streaming, psycopg 3/asyncpg for queries |
| 2 | phase-0 | official `postgres:16` image has no wal2json plugin | test bed Postgres built from a Dockerfile installing `postgresql-16-wal2json` |
| 3 | phase-0, phase-1 | test bed password `qa` was shorter than the redactor's minimum length, so the leak test could never check it | long unique test secrets. Redactor minimum raised to 8 chars and documented |
| 4 | phase-0 | `vault kv put` inside the container would fail (defaults to HTTPS, no token) | `VAULT_ADDR=http://127.0.0.1:8200` + `VAULT_TOKEN` passed |
| 5 | phase-0 | Mongo replica set advertises `mongo:27017`, which the host can't reach | host URL uses `directConnection=true` |
| 6 | phase-0 | server imported `__version__`, which `uv init` doesn't create | added to `__init__.py` |
| 7 | phase-0 | pydantic field `json` shadows a BaseModel method | renamed `json_` with alias `json`, plus `populate_by_name` |
| 8 | phase-0 | Phase 2 needs per-service concurrency limits, but the Environment model lacked them | added `concurrency_per_service` |
| 9 | phase-1, 09 | FastAPI emits OpenAPI **3.1** (JSON Schema 2020-12), which fastjsonschema doesn't fully support | validator chosen by spec version, `jsonschema` 2020-12 for 3.1, `jsonref` fallback |
| 10 | phase-1 | Vault ref format didn't say how the KV v2 mount is split from the path | format `vault:<mount>/<path>#<key>` + hvac call documented |
| 11 | phase-3 | Redis reports `DECR` as `decrby`, so `op: decr` would never match | op normalization table required |
| 12 | phase-3 | Debezium Oracle needs the JDBC driver added and `database.pdb.name` for CDB; Docker `since` takes Unix seconds; socket access is root-level | notes added |
| 13 | phase-6, 09 | `pathspec` used but not installed. Tool catalog in 09 was missing tools defined in the phase guides | install added, catalog synced |

### Known assumptions (not errors, just open decisions)
- Language is Python (recommended, still unchecked in the 07 open decisions)
- Queue: Redis Streams in Phase 7 (NATS is the alternative)
- Library versions and APIs should be rechecked when each phase starts

### Readiness sign-off (2026-12-17)
- Docs 01–09, 9 phase guides, audit fixes: complete
- Prerequisites + pre-flight check documented in [START-HERE.md](START-HERE.md)
- No open decision blocks Phase 0
- Caveat: library APIs and versions were checked against known behaviour, not by running them. Recheck at the start of each phase (procedure in START-HERE §4)
- **Status: ready to start Phase 0**
