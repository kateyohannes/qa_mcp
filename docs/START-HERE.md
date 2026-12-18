# Start here: readiness checklist

**Status (0.2.0):** phases 0–8 are implemented. See [AUDIT.md](AUDIT.md). The 24-hour soak, Jenkins nights, the real ticketing eval, the Claude Code deny rule, and the release tags are still human work.

## 1. Install prerequisites (macOS)

| Tool | Needed from | Install | Verify |
|---|---|---|---|
| Git | Phase 0 | Xcode CLT / `brew install git` | `git --version` |
| Python 3.12+ | Phase 0 | managed by uv | `uv python list` |
| uv | Phase 0 | `brew install uv` | `uv --version` |
| Docker Desktop (or OrbStack/Colima) | Phase 0 | docker.com | `docker compose version` |
| Node.js (for MCP Inspector) | Phase 0 | `nvm install --lts` | `npx --version` |
| Claude Code or Claude Desktop | Phase 0 | — | `claude --version` |
| k6 | Phase 5 | `brew install k6` | `k6 version` |
| Jenkins access | Phase 2 (CLI), 7 (nightly) | existing | — |

Docker resources: give Docker at least **6 GB RAM / 4 CPUs**. The test bed runs Postgres, Mongo,
Redpanda, NATS, Redis, Vault, Jaeger and 2 demo services.

## 2. Pre-flight check

Run this in `qa_mcp/` before starting Phase 0:

```bash
git --version && uv --version && docker compose version && npx --version && echo "ready"
lsof -iTCP -sTCP:LISTEN -P | grep -E ':(5432|27017|19092|4222|6379|8200|16686|8001|8002) ' \
  && echo "⚠ port conflict: stop the services above or change test bed ports" || echo "ports free"
```

## 3. Decisions taken for the start

| Decision | Choice | Can change later? |
|---|---|---|
| Language | Python 3.12 + uv | costly after Phase 1 |
| MCP SDK | official `mcp` (FastMCP), stdio transport | yes |
| Results store | SQLite → Postgres in Phase 7 | yes (same models) |
| Queue | in-process → Redis Streams in Phase 7 | yes (same interface) |
| First real flow (Phase 4) | ticketing purchase | yes |

All other open decisions are in [07-roadmap-and-risks.md](07-roadmap-and-risks.md). None of them block Phase 0.

## 4. Before starting each phase

The docs were checked against known library behaviour, **not by running them**. At the start of each phase:
1. Check the phase's `uv add` packages install and note the versions (`uv tree --depth 1`).
2. Skim the changelog of the main library for that phase (MCP SDK, aiokafka, Debezium, k6) for API changes.
3. If anything differs from the guide, update the phase file and add a line to [AUDIT.md](AUDIT.md).

## 5. Working rules

- Follow the phase guides in order: [phases/README.md](phases/README.md). Finish every checklist item before moving on.
- Each phase ends with a commit (`phase-N: ...`), and the MVP and v1 also get a tag.
- Keep `docs/` updated as the build happens. The docs are the source of truth.

## Journeys and CDC (Phase 9 / B6)

- See every hop a call would follow: ask Claude to run `plan_journey("order-svc", "POST /orders")`.
- Run a journey: `examples/scenarios/order_journey.yaml` (`journey: auto`).
- CDC through Debezium: `docker compose -f testbed/docker-compose.yml --profile cdc up -d && ./testbed/seed.sh`.

## Next action

Open [phases/phase-0-foundations.md](phases/phase-0-foundations.md) and start with **Step 0.1**.
