# 13 — Advanced QA roadmap: suggestions (2026-12-18)

Where qa-mcp stands: it runs API, event and journey tests, side-effect and probe checks, load, fuzzing,
security and chaos, with the AI discovering and analyzing. These suggestions move it from **"runs tests"** to
**"knows how good the tests are, picks the right ones, and catches the bugs microservices actually have."**

Effort: **S** ≤ 2 days · **M** ≤ 1 week · **L** > 1 week. Ordered by value for a Kafka / Oracle / MongoDB /
Redis / Jenkins stack with mobile and USSD clients.

> **Before anything here:** run `pytest -m integration` on the test bed and one real flow on staging
> (see [12-requirements-check.md](12-requirements-check.md)). Everything below assumes that foundation is green.

---

## Tier 1: highest value

### 1. Trace-based testing (OpenTelemetry) · L
The biggest remaining blind spot is **synchronous service-to-service HTTP/gRPC calls**. They're invisible today
except through their side effects.
- Read spans from Jaeger/Tempo by the step's trace id. Add a journey hop kind `call` ("order-svc called
  payment-svc `POST /charge`, 2xx, < 300ms").
- Span assertions: no error spans, max spans per request (finds N+1 queries and chatty services), per-span latency.
- **Learn journeys from traces:** propose `routes`/`on_consume`/`call` hops from observed traffic (human-approved).
  This keeps a 31-service map current without reading code.

### 2. Test effectiveness: "does the suite catch bugs?" · M
Turn the test bed's bug switches into a product feature.
- `mutation_run(suite)`: apply each fault (bug switch, chaos action, Toxiproxy fault, broken consumer), run the
  suite, and record which faults were **caught**.
- Output a **fault-detection score** per service plus the list of *undetected* faults. That list is exactly where
  the AI should write new scenarios.
- This is the strongest answer to "can we trust these tests?"

### 3. Coverage model · M
- **API coverage:** endpoints × status codes × required params actually exercised (from run history + OpenAPI).
- **Event coverage:** topics published/consumed, consumer groups exercised, DLQ paths ever triggered.
- **Journey coverage:** map hops ever observed passing vs. never exercised.
- Tool `coverage_gaps()` → the AI drafts scenarios for the gaps (validated, human-reviewed).

### 4. Test impact analysis (risk-based selection) · M
- git diff (already in gitwatch) → changed services → **only the scenarios and journeys that touch them**,
  plus everything downstream in the map.
- A Jenkins PR gate runs in minutes, and the full regression stays nightly.
- Rank by risk: recent failures, flakiness, change size, number of downstream consumers.

### 5. Messaging correctness suite · M
The bugs that actually hurt event-driven systems:
- **Duplicate delivery:** replay the same message → no duplicate rows (idempotency).
- **Ordering:** per-key ordering holds across partitions or rebalances.
- **Poison message:** bad payload → goes to the DLQ and doesn't block the partition (lag returns to 0).
- **Outbox pattern:** a DB write and its event are both present or both absent (no dual-write gaps).
- **Consumer restart:** stop mid-batch → no lost or double-processed messages after restart (uses chaos).

### 6. Cross-store invariants and reconciliation · M
- Declarative invariants checked after every suite (or on a schedule):
  `sum(orders.qty for event 42) == 100 - seats.available`, "every paid order has exactly one payment",
  "Redis counter == DB counter".
- **Time-to-consistency SLOs** per hop (p95 from journey history), with alerts when a hop drifts.
- Especially valuable for banking flows (debit/credit balance, ledger vs. transaction tables).

### 7. Avro / Protobuf + Schema Registry · M
Enterprise Kafka (including the CBE stack) often uses Avro with a schema registry. Decode payloads per
connection so `key`, `check` and `match` work on them, and gate breaking schema changes in CI
(BACKWARD/FORWARD compatibility).

---

## Tier 2: strong additions

### 8. Service virtualization · M
Stub third-party dependencies (payment gateways, SMS/USSD aggregators, core banking adapters) from their OpenAPI
with Prism or WireMock: deterministic responses, injected failures, latency. Record-and-replay for flows you can't
call in test.

### 9. Differential / shadow testing · L
Send the same scenario to **v1 and v2** (or prod-mirror vs. candidate) and diff responses **and side effects**
(rows, events), with ignore rules for ids and timestamps. This catches regressions no one wrote an assertion for.

### 10. Hypothesis-driven chaos · M
Formalize chaos experiments: steady-state metric → fault (Toxiproxy latency/partition, broker kill, DB failover)
→ verify journeys still complete or degrade as designed → automatic rollback. Report "resilience score" per flow.

### 11. Test data factory · M
- Generate valid payloads from OpenAPI/AsyncAPI schemas with constraints (Faker + schema), seeded for repeatability.
- Per-run unique namespaces by default, which also closes the untraced `match` collision risk.
- PII masking when seeding from production-like data. Automatic teardown per namespace.

### 12. AI-assisted authoring and triage upgrades · M
- **From requirements to scenarios:** user story or acceptance criteria → scenario YAML + journey expectations
  (validated, human-reviewed).
- **Auto-bisect:** when a journey starts failing, find the first git SHA that broke it using stored runs.
- **Flake root-causing:** correlate flaky hops with lag, CPU, time of day, data collisions.
- **Run-over-run trends** in `compare_runs`: "the notifications hop p95 grew 40% over 7 days."
- Keep the AI analysis eval harness as a regression test (see [11-improvements.md](11-improvements.md) #4).

### 13. OWASP API Top 10 pack · M
Extend security checks beyond missing auth, IDOR and mass assignment:
- broken function-level authorization (user calling admin routes)
- rate limiting and resource consumption
- JWT tampering (`alg: none`, expired, wrong audience)
- SSRF probes on URL params, injection fuzzing
- sensitive data in responses or logs

This could share rules with the **secops** project.

### 14. Database performance checks · S–M
Snapshot `pg_stat_statements` / Oracle AWR-lite / Mongo profiler before and after a scenario or load run: new slow
queries, full scans, missing indexes, query-count explosions per request.

---

## Tier 3: platform and polish

### 15. Remote MCP endpoint with auth · M
Streamable HTTP transport plus OAuth/token auth and per-user audit, so CI and teammates share one server. The
Docker image becomes a real MCP endpoint, not just a worker host.

### 16. Results dashboard and notifications · S–M
Pass-rate trend, per-hop latency trend, flake rate, fault-detection score, coverage. Grafana from the existing
metrics, or a dashboard artifact. Optional Jira/issue creation from failure groups (approval-gated).

### 17. Ephemeral environments per PR · L
Spin up changed services + dependencies (k8s namespace or compose project), seed, run the impacted suite,
tear down. Pairs with #4.

### 18. Compliance evidence packs (banking) · M
Signed, immutable run reports with requirement → scenario → result traceability, the audit log, approvals, and
data-handling notes. Useful for bank audits (paperless / CBE).

### 19. Determinism controls · S
Clock-control hooks (time travel for expiry and cut-off rules), seeded randomness, and fixed-ID modes, so
time-dependent bugs reproduce.

### 20. More transports · S–M each
gRPC (with reflection), GraphQL helpers (operation names, error-array checks), and a USSD session simulator
over TCP/HTTP gateways with menu-state assertions. For UI-only bugs, pair with an Appium/Playwright MCP as a
separate suite.

---

## Suggested order

| Quarter | Focus | Items |
|---|---|---|
| Next | Trust what exists | live proof → #2 effectiveness, #3 coverage, #4 impact selection |
| Then | Catch event-driven bugs | #5 messaging correctness, #6 invariants, #7 Avro, #1 tracing |
| Later | Scale and assurance | #8–#14 |
| Platform | Team use | #15–#20 |

**Quick wins (≤ 2 days each):** #19 determinism controls, the `with_journeys` non-HTTP fix, invariants v0 (#6 as
SQL probes run after each suite), `compare_runs` trends, Jira export of failure groups.
