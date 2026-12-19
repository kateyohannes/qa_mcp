# Phase 0 — Foundations (week 1)

**Goal:** a project skeleton Claude can connect to, a local test bed with all the
infrastructure, and demo services with bugs that can be switched on, to test the tool against.

**Done when:** Claude calls `health`, the test bed is up, and validating an invalid
scenario returns clear errors.


## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ done.** Code: `pyproject.toml`, `src/qa_mcp/server.py`, `src/qa_mcp/config/`, `testbed/`, `schemas/`.

Where the code differs from this guide (the code is correct):
- mcp **2.3**: `MCPServer` (from `mcp.server.mcpserver`) replaces `FastMCP`. The snippet below is updated.
- Images pinned: `redpandadata/redpanda:v24.3.1`, `jaegertracing/all-in-one:1.62.0`, `nats:2.10`. NATS/Jaeger have no shell, so no compose healthcheck.
- Demo services use `kafka-python-ng` 2.2.3 (`kafka-python` 2.0.2 breaks on Python 3.12).
- The test bed grew: MySQL 8.0, Oracle Free (`gvenzl/oracle-free:23-slim-faststart`) and RabbitMQ 3.13.
- `.gitignore` had `reports/`, which also ignored `src/qa_mcp/reports/`. That's fixed in `71d6ff4`, so a fresh clone now imports correctly.
- ✅ Version **0.2.0** with `CHANGELOG.md` (`070185d`).
- ✅ H1 fixed (`aff8d96`): `tests/conftest.py` isolates unit tests from Redis and the real reports tree.

---

## Step 0.1 — Initialize the project

```bash
cd ~/Development/_personal_project/mcp/qa_mcp
uv init --package --name qa-mcp .
uv add "mcp[cli]" pydantic pyyaml structlog
uv add --dev pytest pytest-asyncio ruff mypy pre-commit types-PyYAML
```

`uv init --package` creates `src/qa_mcp/__init__.py`. Add a version to it (the server imports this):

```python
__version__ = "0.0.1"
```

`pyproject.toml` additions:

```toml
[project.scripts]
qa-mcp = "qa_mcp.server:main"

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
markers = ["integration: needs testbed running"]

[tool.ruff]
line-length = 100
[tool.ruff.lint]
select = ["E", "F", "I", "B", "UP", "ASYNC"]

[tool.mypy]
strict = true
```

`.pre-commit-config.yaml`: ruff (lint + format) and mypy.
`.gitignore`: `.venv/`, `__pycache__/`, `.env`, `reports/`, `*.db`.

## Step 0.2 — Create the layout

```bash
mkdir -p src/qa_mcp/{config,secrets,spec,runner,engine,watchers,infra,perf,analysis,discovery,gitwatch,store,reports}
mkdir -p tests/{unit,integration,fixtures} testbed/demo-services schemas examples/{environments,scenarios}
find src/qa_mcp -type d -exec touch {}/__init__.py \;
```

## Step 0.3 — Test bed infrastructure

`testbed/docker-compose.yml` (local development only, never reused for real environments):

```yaml
services:
  postgres:
    build: ./postgres            # postgres:16 + wal2json (Dockerfile below)
    environment: { POSTGRES_USER: qa, POSTGRES_PASSWORD: qa-pg-Local-7731, POSTGRES_DB: shop }
    command: ["postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=10"]
    ports: ["5432:5432"]
    healthcheck: { test: ["CMD", "pg_isready", "-U", "qa"], interval: 5s }

  mongo:
    image: mongo:7
    command: ["--replSet", "rs0", "--bind_ip_all"]
    ports: ["27017:27017"]
    healthcheck:
      test: ["CMD", "mongosh", "--quiet", "--eval",
             "try{rs.status().ok}catch(e){rs.initiate({_id:'rs0',members:[{_id:0,host:'mongo:27017'}]}).ok}"]
      interval: 5s

  redpanda:
    image: redpandadata/redpanda:v24.3.1
    command: ["redpanda", "start", "--mode", "dev-container", "--smp", "1",
              "--kafka-addr", "internal://0.0.0.0:9092,external://0.0.0.0:19092",
              "--advertise-kafka-addr", "internal://redpanda:9092,external://localhost:19092"]
    ports: ["19092:19092"]

  nats:
    image: nats:2.10
    command: ["-js"]
    ports: ["4222:4222", "8222:8222"]

  redis:
    image: redis:7
    command: ["redis-server", "--notify-keyspace-events", "KEA"]
    ports: ["6379:6379"]

  vault:
    image: hashicorp/vault:1.17
    environment: { VAULT_DEV_ROOT_TOKEN_ID: dev-only-token, VAULT_ADDR: "http://127.0.0.1:8200" }
    cap_add: [IPC_LOCK]
    ports: ["8200:8200"]

  jaeger:
    image: jaegertracing/all-in-one:1.62.0
    environment: { COLLECTOR_OTLP_ENABLED: "true" }
    ports: ["16686:16686", "4317:4317", "4318:4318"]
```

`testbed/postgres/Dockerfile` (the official image does **not** include wal2json):

```dockerfile
FROM postgres:16
RUN apt-get update && apt-get install -y postgresql-16-wal2json && rm -rf /var/lib/apt/lists/*
```

**Test bed passwords must be long and unique** (e.g. `qa-pg-Local-7731`, not `qa`). The
Phase 1 redactor ignores values shorter than 8 characters, so a short password could never be tested for leaks.

**MongoDB from the host:** the replica set advertises `mongo:27017`, which the host can't
resolve. Connect from the host with `mongodb://localhost:27017/?directConnection=true`.

`testbed/seed.sh`: creates the tables (`orders`, `seats`, `payments`), Mongo `audit` collection,
Kafka topics (`order.created`, `payment.completed`, `order.dlq`), and puts test secrets into Vault:

```bash
docker compose exec -e VAULT_TOKEN=dev-only-token vault vault kv put secret/shop/postgres username=qa password=qa-pg-Local-7731
```

## Step 0.4 — Demo services with bugs you can switch on

Two small FastAPI services in `testbed/demo-services/`, added to the compose file.

**order-svc**
- `POST /auth/login` → `{access_token}`
- `POST /orders {event_id, qty}`: inserts into `orders`, updates `seats`, `DECRBY event:{id}:available`,
  inserts a Mongo `audit` doc, publishes `order.created` (with `traceparent` header) → `201 {id, status}`
- `GET /orders/{id}`
- serves `/openapi.json` (FastAPI does this automatically)

**payment-svc**
- consumes `order.created` (group `payment-svc`), inserts into `payments`, publishes `payment.completed`

**Bug switches** (env vars, so each check can be proven to catch them):

| Variable | Effect | Must be caught by |
|---|---|---|
| `BUG_WRONG_SCHEMA=1` | `POST /orders` returns `order_id` instead of `id` | schema validation (Phase 1) |
| `BUG_NO_REDIS_DECR=1` | skips the Redis decrement | Redis watcher (Phase 3) |
| `BUG_PAYMENT_NO_CONSUME=1` | payment-svc doesn't consume | Kafka consumed check (Phase 3) |
| `BUG_ERROR_LOG=1` | logs `ERROR` on every order | Docker log check (Phase 3) |
| `BUG_SLOW_MS=500` | adds latency to `POST /orders` | perf regression (Phase 5) |
| `BUG_DLQ=1` | payment-svc sends messages to `order.dlq` | DLQ check (Phase 3) |

Toggle with: `BUG_PAYMENT_NO_CONSUME=1 docker compose up -d payment-svc`.

## Step 0.5 — MCP server skeleton

`src/qa_mcp/server.py`:

```python
from mcp.server.mcpserver import MCPServer
from qa_mcp import __version__

# mcp 2 renamed FastMCP to MCPServer. See AUDIT.md.
mcp = MCPServer("qa-mcp", version=__version__)

@mcp.tool()
def health() -> dict:
    """Return qa-mcp version and status."""
    return {"status": "ok", "version": __version__}

def main() -> None:
    mcp.run()  # stdio transport

if __name__ == "__main__":
    main()
```

Register in Claude Code:

```bash
claude mcp add qa-mcp -- uv run --directory ~/Development/_personal_project/mcp/qa_mcp qa-mcp
```

Or in Claude Desktop (`claude_desktop_config.json`):

```json
{ "mcpServers": { "qa-mcp": {
    "command": "uv",
    "args": ["run", "--directory", "/Users/jeo/Development/_personal_project/mcp/qa_mcp", "qa-mcp"] } } }
```

Debug with the inspector: `npx @modelcontextprotocol/inspector uv run qa-mcp`.

## Step 0.6 — Config models

`src/qa_mcp/config/models.py` (pydantic v2, `extra="forbid"` everywhere so typos fail loudly):

```python
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field

class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

class Connection(Strict):
    kind: Literal["postgres", "mongo", "oracle", "mysql", "kafka", "nats", "redis", "docker", "vault"]
    url: str                    # may contain secret refs: "postgres://{{secret:db_user}}:{{secret:db_pass}}@host/db"
    read_only: bool = True

class Environment(Strict):
    name: str
    base_urls: dict[str, str]   # service -> URL
    connections: dict[str, Connection]
    secrets: dict[str, str] = {}  # alias -> ref ("vault:secret/shop/postgres#password", "env:API_KEY")
    allow_load: bool = False
    is_production: bool = False
    concurrency_per_service: dict[str, int] = {}   # used by the Phase 2 worker pool

class DbExpect(Strict):
    source: str; table: str; op: Literal["INSERT", "UPDATE", "DELETE"]
    match: dict[str, object] = {}; count: int | None = None

class KafkaExpect(Strict):
    topic: str; consumed_by: str | None = None; within: str = "5s"; match: dict[str, object] = {}

class RedisExpect(Strict):
    key: str; op: str

class LogExpect(Strict):
    container: str; no_match: str | None = None; match: str | None = None

class Expect(Strict):
    status: int | list[int] | None = None
    schema_: bool = Field(False, alias="schema")
    json_: dict[str, object] = Field({}, alias="json")   # jsonpath -> expected (alias: `json` shadows a BaseModel method)
    max_ms: int | None = None
    db: list[DbExpect] = []; kafka: list[KafkaExpect] = []
    redis: list[RedisExpect] = []; logs: list[LogExpect] = []

class Step(Strict):
    name: str
    call: str                              # "POST /orders"
    service: str | None = None             # required when the environment has more than one base_url
    headers: dict[str, str] = {}; body: object | None = None
    extract: dict[str, str] = {}           # var -> jsonpath
    expect: Expect = Expect()

class Scenario(Strict):
    scenario: str
    tags: list[str] = []
    vars: dict[str, object] = {}
    steps: list[Step]
    teardown: list[Step] = []

class ServiceEntry(Strict):
    repo: str | None = None; paths: list[str] = []; last_analyzed_sha: str | None = None
    depends_on: list[str] = []; openapi: str | None = None; container: str | None = None
    db: dict[str, object] = {}; publishes: list[str] = []; consumes: list[str] = []
    cache: list[str] = []; secrets: dict[str, str] = {}

class ServiceMap(Strict):
    services: dict[str, ServiceEntry]
    flows: list[str] = []
```

`scripts/export_schemas.py` writes `Scenario.model_json_schema()` etc. to `schemas/*.json`.
In VS Code, add `# yaml-language-server: $schema=../../schemas/scenario.json` at the top of
YAML files to get autocomplete.

## Step 0.7 — Validation tools

```python
@mcp.tool()
def validate_scenario(yaml_text: str) -> dict:
    """Validate a scenario YAML. Returns ok or a list of errors with paths."""
    try:
        Scenario.model_validate(yaml.safe_load(yaml_text)); return {"ok": True}
    except ValidationError as e:
        return {"ok": False, "errors": [{"path": ".".join(map(str, x["loc"])), "msg": x["msg"]} for x in e.errors()]}
```

`validate_service_map` works the same way, and also checks that every name in `depends_on`
and `flows` exists in `services`.

---

## Testing

**Unit** (`tests/unit/test_models.py`):
- a valid `examples/scenarios/ticket_purchase.yaml` parses
- an unknown field (`stauts: 201`) → error whose path includes `stauts`
- wrong op (`op: INSERTED`) → error
- a service map with `depends_on: [missing]` → error

**Test bed smoke** (`tests/integration/test_testbed.py`, marked `integration`):
- Postgres: `SHOW wal_level` → `logical`
- Mongo: `rs.status().ok == 1`
- Redpanda: the topic list includes `order.created`
- Redis: `CONFIG GET notify-keyspace-events` includes `K`/`E`
- Vault: read `secret/shop/postgres`
- Demo: `POST /orders` returns 201, and payment-svc writes a `payments` row within 5s

```bash
docker compose -f testbed/docker-compose.yml up -d && ./testbed/seed.sh
uv run pytest -m "not integration"
uv run pytest -m integration
```

## Confirm (checklist)

- [ ] `uv run pytest` is green; ruff and mypy pass
- [ ] `docker compose ps`: all services healthy
- [ ] Each bug switch visibly changes demo behaviour (check by hand once)
- [ ] MCP Inspector lists `health`, `validate_scenario`, `validate_service_map`
- [ ] In Claude: "call qa-mcp health" → returns the version
- [ ] In Claude: give it a scenario with a typo → clear error with the field path
- [ ] Commit: `phase-0: foundations`
