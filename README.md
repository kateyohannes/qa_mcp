# qa-mcp

An MCP server that does Quality Assurance across a multi-service system. It connects to
databases, message brokers, caches, containers and secret stores. It reads OpenAPI specs,
runs API, functional, load and performance tests, and gives the results to an AI agent
for analysis.

> **Status (2026-12-18, v0.3.0, branch `e2e-journeys`): journeys (Kafka/NATS/RabbitMQ), Debezium CDC, HTTP/WS/SSE/TCP steps, probes, correlation, spawned workers, and production hardening (`infra` results, self-healing watchers, readiness, logging, shutdown/recovery, CI). 351 unit tests pass and the integration suite passes on the test bed (55/56, one order-dependent flake; Oracle CDC not run). MCP over stdio, or streamable HTTP with a bearer token (`QA_MCP_TRANSPORT=http`).** New here? Start with [docs/15-getting-started-on-your-project.md](docs/15-getting-started-on-your-project.md).
> Details: [docs/AUDIT.md](docs/AUDIT.md). Setup: [docs/START-HERE.md](docs/START-HERE.md).

Approvals: `qa-mcp-cli pending` prints the code on a terminal, then `qa-mcp-cli approve <id>` confirms it. Deny `Bash(qa-mcp-cli approve:*)` and `Bash(qa-mcp-cli pending:*)` in Claude Code so the agent cannot approve itself.

## Install globally

`uv tool install` does not take `--all-extras`. Name the extras on the path. This puts `qa-mcp`, `qa-mcp-cli`, and `qa-worker` on your PATH (`~/.local/bin`). `--editable` follows this checkout, so you do not reinstall after every edit. Drop `--editable` for a frozen wheel; that wheel keeps reports and the SQLite store in `~/.qa-mcp`.

```bash
uv tool install --editable --force \
  "$HOME/Development/_personal_project/mcp/qa_mcp[fuzz,mongo,mysql,nats,oracle,rabbitmq,vault]"
```

Omit extras you do not use, for example `[mongo,vault]`. Kafka, Postgres, Redis, and Docker are always installed.

Cursor does not see a binary until you register it. In `~/.cursor/mcp.json` (every session) or a project's `.cursor/mcp.json` (that project only):

```json
{
  "mcpServers": {
    "qa-mcp": {
      "command": "qa-mcp",
      "env": {
        "QA_MCP_WORKSPACE": "${workspaceFolder}"
      }
    }
  }
}
```

The global Cursor registration above creates `.qa-mcp/` inside the active project at startup.
Place YAML in `environments/`, `scenarios/`, `suites/`, `load/` and `maps/` inside that folder.
The default map is `.qa-mcp/service-map.yaml`. Reports, audit logs and SQLite stay under
`.qa-mcp/reports/` and are ignored by Git. Run `health` to confirm `config_dirs` and `reports_dir`.
Existing files are preserved. Keep credentials in secret references, not YAML. For clients without
workspace substitution, start `qa-mcp` from the project directory or set an absolute `QA_MCP_WORKSPACE`.
Workspace mode defaults to the in-process queue. Explicit `QA_MCP_HOME` or `QA_MCP_CONFIG_ROOTS`
keeps the existing custom configuration instead of initializing a workspace.

Configured roots take precedence over bundled examples. Use one registration per project for isolation:
the default reports and SQLite store are namespaced by the ordered `QA_MCP_CONFIG_ROOTS` list.
Multiple roots in one registration share storage; the first matching config wins. Explicit
`QA_MCP_REPORTS` and external database/queue settings must also be distinct for isolated projects.
Run from this source checkout without a workspace variable to use the bundled `examples/`.

### Agent workflow

Restart QA-MCP after upgrading. The server sends brief instructions at initialization;
clients supporting MCP prompts can request `qa_workflow` for the full playbook.
For Cursor, install the [skill](src/qa_mcp/skills/qa-mcp/SKILL.md) as
`~/.cursor/skills/qa-mcp/SKILL.md` for all workspaces. In a new chat, try
`/qa-mcp Verify all services in the local test environment and report missing evidence.`
Skill selection is agent-driven, not a server-side execution gate.

The workflow covers project readiness, contracts, role-specific scenarios, downstream
verification and redacted project-local journals. OTP tests require an approved
test fixture or dedicated test sink, never codes scraped from application logs.

### Evidence and upgrade notes

- For a complete ticket purchase, compensation, consumer outage, duplicate delivery and
  deliberately corrupted payment, run the [ten-service commerce lab](testbed/commerce/README.md).
  It uses an isolated Compose project and a restarted QA-MCP stdio server. The original shop
  fixtures remain available for existing integration tests.
- Restart long-running servers and workers after updating. `health()` exposes the loaded Python
  source fingerprint, start time and `restart_required`. Bind local or separately hosted schemas
  with `spec_sources: {service: /absolute/path/to/openapi.yaml}` in the environment.
- PostgreSQL observation no longer provisions database objects. Configure `options.slot` for a
  **dedicated** pre-created `wal2json` slot per active reader, or use external CDC. The replication
  reader advances that slot; monitor WAL retention. Bare table names mean `public` for PostgreSQL.
  Legacy `read_only: false` reads existing audit infrastructure only. Previously installed triggers
  are not removed automatically. Have the database owner review them separately.
- New disposable Compose volumes provision slots on first initialization. Existing volumes need the
  matching plugin, logical WAL settings and provisioning by their owner (`testbed/postgres/slots.sql`
  or `platform/sql/002_evidence.sql`). Do not delete existing volumes to upgrade.
- HTTP defaults to 2xx. Specify negative statuses explicitly. `observe_only: true` never passes.
  `count` means exactly that many changes during the observation window; use `delta: {available: -2}`
  for a signed field change. `{{ run_key }}` is a fresh scenario identifier unless supplied in vars.
- Set `strict_evidence: true` in the environment for release tests. Require explicit HTTP status,
  database evidence for successful writes and an independent SQL `probe` for the final state of
  mutations. For declared event workflows also supply a consumer check and separate SQL probes
  tagged `stage: business` and `stage: final`. A consumer offset or ack alone is not business proof.
  Scope probes by extracted business IDs and assert `rows` or `expect`. For individual steps use
  `expect.required_stages: [api, database, publish, consume, business, final]` as applicable.
  Missing required evidence is non-passing. Standard mode grades only configured checks.
- To exercise both observer modes, build `docker build -t qa-mcp-evidence-pg:local testbed/postgres`
  and run `QA_ISOLATED=1 uv run --all-extras pytest tests/integration/test_evidence_isolated.py`.
  This creates disposable PostgreSQL and JetStream containers on random loopback ports.

## Using with Claude Code

```bash
claude mcp add qa-mcp \
  -e QA_MCP_CONFIG_ROOTS="$HOME/Development/ecommerce/qa:$HOME/Development/ticketing/qa" \
  -- qa-mcp
```

The same registration works with `uv run` when you have not installed the tool:

```bash
claude mcp add qa-mcp \
  -e QA_MCP_CONFIG_ROOTS="$HOME/Development/ecommerce/qa:$HOME/Development/ticketing/qa" \
  -- uv run --all-extras --directory ~/Development/_personal_project/mcp/qa_mcp qa-mcp
```

- **Backends are extras:** Kafka, Postgres, Redis and Docker are always installed. Oracle, Mongo, MySQL, RabbitMQ,
  NATS, Vault and Schemathesis fuzzing are extras (`oracle`, `mongo`, `mysql`, `rabbitmq`, `nats`, `vault`, `fuzz`).
  `--all-extras` installs them all; use `--extra mongo --extra nats` for just what you need. A missing one fails with
  the install command.
- **Approval guard:** `readiness` reports `approval_guard`, and `qa-mcp-cli doctor` exits 1, when no Claude Code
  deny rule blocks `qa-mcp-cli approve`/`pending` (checked in `~/.claude/settings*.json`, managed settings and the
  project's `.claude/`).
- **Remote clients:** `QA_MCP_TRANSPORT=http QA_MCP_HTTP_TOKEN=$(openssl rand -hex 32) qa-mcp` serves
  `http://127.0.0.1:8765/mcp`; clients send `Authorization: Bearer <token>`. It won't start without a 24+ character
  token. Set `QA_MCP_HTTP_HOST`/`QA_MCP_HTTP_PORT` to change the bind, and put TLS in front before binding wider.
- **Home:** reports, the default SQLite store and the bundled examples live in the checkout when you run from
  source, in `~/.qa-mcp` for an installed wheel, or in `QA_MCP_HOME` when set.
- **Report retention:** on start the server prunes run reports older than 30 days beyond the newest 200
  (`QA_MCP_RETENTION_DAYS`, `QA_MCP_RETENTION_KEEP_LAST`, `QA_MCP_RETENTION=off`). Baselines, live runs and pending
  map patches are never deleted, and nothing is deleted when the run store can't be read.
- **`QA_MCP_CONFIG_ROOTS`** (optional, `:`-separated): your own QA folders, each with `environments/`, `scenarios/`,
  `suites/`, `load/`, `maps/` or a `service-map.yaml`. qa-mcp loads them by name, next to its own `examples/`. Only you
  set this, when registering the server. No tool can widen it. Your home folder or `/` is refused as too broad.
- **Queue:** the default `QA_MCP_QUEUE=auto` uses Redis when it answers and otherwise runs jobs in-process, so no
  Redis is needed for local use. Set `redis` or `memory` to force one. External `qa-worker`s always need Redis.
- **Long runs:** `start_run(suite, env, wait_seconds=600)` or `wait_for_run(run_id)` wait with progress updates
  (up to 900s per call) and return the summary when the run finishes. If `finished` is false, Claude calls
  `wait_for_run` again. If your Claude Code cuts long tool calls short, lower `timeout_seconds` or raise its MCP
  tool timeout (`MCP_TOOL_TIMEOUT`, in ms, when starting `claude`).
- **Isolation:** set `QA_MCP_EXECUTION=spawn` (with Redis) and the server starts its own `qa-worker`
  processes, so long suites don't run inside the MCP process.
- **Trustworthy results:** if qa-mcp cannot watch a dependency (broker down, buffer overflow, unreadable offsets)
  the check is reported as `infra` and a run with only such failures ends as `error`, never `failed`. Call
  `readiness` before a big suite; see [production readiness](docs/14-production-readiness.md) for logging, limits,
  shutdown and the Postgres run store.
- **Correlation:** if your services propagate their own id (e.g. `X-Correlation-Id`) instead of `traceparent`, set
  `correlation:` in the environment (request header, message headers, payload fields, DB columns).
- **Required:** keep the deny rules in [`.claude/settings.json`](.claude/settings.json) (or copy them to
  `~/.claude/settings.json`). They stop the agent from running `qa-mcp-cli approve`/`pending` itself.
- Check with `/mcp` inside Claude Code. Then try: *"plan the journey for POST /orders on order-svc"*,
  *"run order_journey on local and analyze it"*, *"start the smoke suite on local and wait for it"*.

## Core idea

The work is split into three phases, and the AI is **not** in the execution loop:

```
 ① DISCOVER (AI)            ② EXECUTE (MCP only)          ③ ANALYZE (AI)
 read code, specs,    →     run scenarios, watchers,  →   read results, find
 compose, env refs          load tests, collect data       root causes, report
        │                          ▲                              │
        └── writes service map ────┘                              │
            (reviewed by human)        ◄── re-run / new tests ────┘
```

- **AI**: works out how services are wired, writes the service map (with credential
  *references* only), analyzes test results, finds issues and writes the report.
- **MCP**: runs every test deterministically and handles watchers, load tests and
  evidence collection. Jenkins can trigger the same runs without any AI.
- **Git**: detects code changes. The AI only reviews the subset of changes that needs
  interpretation.

## Docs

| # | Document | Contents |
|---|---|---|
| 01 | [Requirements](docs/01-requirements.md) | Required capabilities and expected results |
| 02 | [Architecture](docs/02-architecture.md) | Components, arm → act → collect → assert, scenario format |
| 03 | [Capabilities](docs/03-capabilities.md) | How each integration (DB, Kafka/NATS, Redis, Docker, Vault, OpenAPI) is built |
| 04 | [Language & performance](docs/04-language-and-performance.md) | Python vs Go, scaling to 1000+ scenarios, worker model |
| 05 | [AI role](docs/05-ai-role.md) | Discover / Execute / Analyze split, service map, MCP tools by phase |
| 06 | [Change detection with git](docs/06-change-detection-git-diff.md) | git diff → rules → AI review only where needed |
| 07 | [Roadmap & risks](docs/07-roadmap-and-risks.md) | Build order, pitfalls, open decisions |
| 08 | [Suggestions](docs/08-suggestions.md) | Design review: tracing, AsyncAPI, test data, baselines, failure testing, MVP scope |
| 09 | [Build plan](docs/09-build-plan.md) | Overview of phases 0–8: stack, repo layout, tasks, acceptance checks |
| 10 | [Journey testing](docs/10-journey-testing.md) | Multi-hop flow checks: current support, gaps, proposed dynamic journeys |
| 11 | [Improvements](docs/11-improvements.md) | Prioritized next steps after the end-to-end fix |
| 12 | [Requirements check](docs/12-requirements-check.md) | Original requirements vs. what is built, verified, or missing |
| 13 | [Advanced QA roadmap](docs/13-advanced-qa-roadmap.md) | Prioritized suggestions: tracing, test effectiveness, coverage, impact selection, messaging correctness, and more |
| 14 | [Production readiness](docs/14-production-readiness.md) | Limitations that can give a false verdict or block operation, with the fix order (P0 trust, P1 operability, P2 scale/release) |
| 15 | [Getting started on your project](docs/15-getting-started-on-your-project.md) | Install, register in Claude Code, environment, service map, first journey, suites, load, CI, troubleshooting |
| — | [Phase guides](docs/phases/README.md) | One detailed file per phase: how to build, test and confirm |
| — | [Audit log](docs/AUDIT.md) | Documentation audits and the fixes applied |
| — | [Start here](docs/START-HERE.md) | Prerequisites, pre-flight check, start decisions, next action |
| — | [Fix prompt](docs/prompts/fix-code-audit-blockers.md) | Agent prompt to fix code audit blockers B1–B7 + hygiene |
| — | [Phase 9 prompt](docs/prompts/phase-9-journey-testing.md) | Agent prompt to build dynamic journey testing |
