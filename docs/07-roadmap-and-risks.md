# 07 — Roadmap & risks

## Build order

> The detailed phase-by-phase plan is in [09-build-plan.md](09-build-plan.md). This is the summary.

1. **MVP (one flow end to end, e.g. ticket purchase):** OpenAPI loader, step runner, Postgres watcher, Docker logs, trace-ID injection, JSON report.
2. **Watchers:** MongoDB, Redis, Kafka/Redpanda, NATS. Debezium for Oracle.
3. **Performance:** k6 load/performance with Docker stats correlation.
4. **Platform:** Vault integration, JUnit/HTML reports, CI (Jenkins) mode, job queue + workers.
5. **AI layer:** service map discovery, git-diff classifier, failure grouping + analysis
   tools, `compare_runs`.

6. **Journeys (Phase 9):** structured flows → automatic hop-by-hop journey checks. After the audit blockers are fixed.

## Pitfalls

1. **Context size:** never return raw logs or thousands of events to the AI. Filter and
   summarize in the tool, and keep the full data in report files.
2. **Determinism:** AI-generated scenarios are saved as YAML and rerun by code. The AI
   never runs tests live.
3. **Safety:** read-only DB users, environment allowlist, no load tests on production,
   secrets never in AI context.
4. **Timing:** arm watchers before acting, and use `within:` windows for async consumers.
5. **Long-running memory:** stream results out. Don't accumulate them in process.

## Open decisions

- [x] Language: Python 3.12 + uv (decided at start, see START-HERE §3)
- [ ] Job queue: Redis vs NATS
- [ ] Result store: Postgres vs files
- [ ] Service map schema (full spec + validation): next step
- [ ] Monorepo vs per-service repos for git tracking
- [ ] Tracing: OpenTelemetry + Jaeger vs Tempo (see 08 §1)
- [ ] Adopt AsyncAPI for Kafka topics + contract tests (Pact / schema registry)
- [ ] Use Schemathesis for API tests and Testcontainers for isolated infra
- [ ] Test data strategy: per-worker data + teardown vs fresh environment per run
- [ ] Result history store for flakiness + performance baselines
- [ ] Failure testing (stop/pause containers) scope
- [ ] Expose service map / reports as MCP resources and analysis prompts
- [ ] secops integration (security checks from OpenAPI)
