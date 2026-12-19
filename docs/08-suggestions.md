# 08 — Suggestions (design review)

These are ordered by value.

## 1. Use trace IDs instead of time windows
Matching DB, Kafka and log events by time window + run ID will produce false matches
across 31 services. Instead:
- inject a W3C `traceparent` header for every test step
- propagate it with OpenTelemetry through services **and Kafka message headers**
- collect traces in Jaeger or Tempo

Analysis then gets the exact path each request took and where it broke, rather than
guessing the path from the service map.

## 2. Add AsyncAPI and contract tests
OpenAPI covers HTTP only. **AsyncAPI** describes topics, message schemas, producers and
consumers, so it:
- validates Kafka messages against schemas, the same way HTTP responses are validated
- generates much of the service map from specs instead of the AI reading code

Add **contract tests** (Pact or schema-registry compatibility checks). A silent change to
an event schema is a top cause of breakage in a 31-service system.

## 3. Reuse existing tools
- **Schemathesis**: property-based API tests generated from OpenAPI ("API test" almost for free).
- **Testcontainers**: a fresh Kafka, Mongo or Redis per suite.
- **k6**: load and performance testing (already planned).

Spend the effort on what's new: cross-service side-effect assertions + AI analysis.

## 4. Test data and isolation
1000+ concurrent scenarios will collide on shared data (seats, accounts, balances).
- unique prefixed IDs and test accounts per worker
- teardown steps in scenarios, or a fresh environment per run

Shared data is the main source of flaky results.

## 5. Flakiness tracking and performance baselines
Store results over time:
- automatically flag scenarios that flip pass/fail with no code change as **flaky**, so the AI skips the noise
- store the p95 per endpoint as a **baseline** and fail when it regresses by more than X%

`compare_runs` depends on this.

## 6. Failure testing
Use the Docker connection to stop or pause containers mid-flow, e.g. stop `payment-svc`,
then verify retries, the DLQ, and recovery once it's back. This tests resilience, which
is where distributed systems usually fail.

## 7. Use more of MCP
- **Resources**: service map, reports and specs, which the AI reads directly.
- **Prompts**: fixed analysis templates ("analyze run X", "triage group Y").
- **Progress notifications** for long runs, instead of checking `run_status` repeatedly.

## 8. Narrow the MVP
Prove **one flow end to end** (ticket purchase: Postgres + Kafka + Redis + Docker logs +
AI report) before scaling to 31 services. Scaling after that is mostly configuration.

## 9. Connect to secops (optional)
The spec loader + step runner can do basic security checks: missing auth, IDOR
(swapping IDs between users), mass assignment. This could share the spec loader with the
secops project.
