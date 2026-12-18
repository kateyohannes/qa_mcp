# qa-mcp

An MCP server that does Quality Assurance across a multi-service system. It connects to
databases, message brokers, caches, containers and secret stores. It reads OpenAPI specs,
runs API, functional, load and performance tests, and gives the results to an AI agent
for analysis.

> **Status (2026-12-18, v0.3.0, branch `e2e-journeys`): journeys (Kafka/NATS/RabbitMQ), Debezium CDC, HTTP/WS/SSE/TCP steps, probes, correlation, spawned workers, and production hardening (`infra` results, self-healing watchers, readiness, logging, shutdown/recovery, CI). 351 unit tests pass and the integration suite passes on the test bed (55/56, one order-dependent flake; Oracle CDC not run). MCP over stdio, or streamable HTTP with a bearer token (`QA_MCP_TRANSPORT=http`).** New here? Start with [docs/15-getting-started-on-your-project.md](docs/15-getting-started-on-your-project.md).
> Details: [docs/AUDIT.md](docs/AUDIT.md). Setup: [docs/START-HERE.md](docs/START-HERE.md).

Approvals: `qa-mcp-cli pending` prints the code on a terminal, then `qa-mcp-cli approve <id>` confirms it. Deny `Bash(qa-mcp-cli approve:*)` and `Bash(qa-mcp-cli pending:*)` in Claude Code so the agent cannot approve itself.

## Using with Claude Code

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
