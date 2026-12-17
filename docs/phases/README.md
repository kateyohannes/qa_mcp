# Build phases

Each file is a complete guide for one phase: **build steps → tests → confirmation checklist**.
Don't start a phase until the previous phase's checklist is fully ticked.

| Phase | File | Weeks | Result |
|---|---|---|---|
| 0 | [Foundations](phase-0-foundations.md) | 1 | Skeleton, test bed, demo services with bugs you can switch on, config models |
| 1 | [Spec, secrets, runner](phase-1-spec-secrets-runner.md) | 2–3 | OpenAPI loader, secret refs + redaction, chained step runner |
| 2 | [Run engine & reports](phase-2-run-engine-reports.md) | 4 | Concurrent runs, store, JSON/JUnit/HTML, Jenkins CLI |
| 3 | [Watchers & assertions](phase-3-watchers-assertions.md) | 5–7 | DB/Kafka/NATS/Redis/Debezium/Docker watchers, bug matrix |
| 4 | [MVP & analysis](phase-4-mvp-analysis.md) | 8 | Real flow, evidence bundles, failure grouping, AI analysis → **v0.1.0** |
| 5 | [Performance](phase-5-performance.md) | 9–10 | k6 generation, Docker stats, baselines, regressions |
| 6 | [Discovery & gitwatch](phase-6-discovery-gitwatch.md) | 11–13 | Service map, repo scan, AsyncAPI, git diff → AI review → approved patch |
| 7 | [Scale & hardening](phase-7-scale-hardening.md) | 14–16 | Distributed workers, data isolation, flaky tracking, safety, soak → **v1.0.0** |
| 8 | [Extensions](phase-8-extensions.md) | ongoing | Schemathesis, contracts, failure injection, security checks |

## The test bed bug matrix (grows with each phase)

| Bug switch | Introduced | Caught in |
|---|---|---|
| `BUG_WRONG_SCHEMA` | 0 | 1 (schema validation) |
| `BUG_NO_REDIS_DECR` | 0 | 3 (Redis watcher) |
| `BUG_PAYMENT_NO_CONSUME` | 0 | 3 (Kafka consumed check) |
| `BUG_DLQ` | 0 | 3 (DLQ check), 8.3 |
| `BUG_ERROR_LOG` | 0 | 3 (Docker log check) |
| `BUG_SLOW_MS` | 0 | 5 (perf regression) |
| `BUG_500_ON_NEGATIVE_QTY` | 8.1 | 8.1 (Schemathesis) |
| `BUG_IDOR` | 8.4 | 8.4 (security checks) |
