# Phase 8 — Extensions (ongoing)

These modules are independent. Each follows the same pattern: **build → test against the test bed
with a known defect → confirm in Claude**. Do them in whatever order the real systems need.


## Implementation status (revalidated at `71d6ff4`, 2026-12-17)

**Status: ✅ done, one blocker open.** Code: `ext/fuzz.py`, `ext/contracts.py`, `ext/inject.py`, `ext/security.py`, `ext/notify.py`, `watchers/mysql.py`, `watchers/rabbit.py`.

Where the code differs: schemathesis 4.36.3 (checks: `not_a_server_error`, `status_code_conformance`, `negative_data_rejection`). **No `oasdiff`**: `check_contracts` is a built-in OpenAPI/AsyncAPI BACKWARD diff, also attached to gitwatch. **Pact**: `pact_breaking` diffs Pact interactions against the provider OpenAPI. **RabbitMQ** acks come from the management API. Notifications go to a file, plus Slack/Telegram/SMTP when configured.

- ✅ B2 fixed: fuzzing, security checks and chaos go through `policy.require`. ✅ B1 fixed: `inject_failure` takes no `approved_by` and needs a human approval.
- ⬜ **B7**: security checks and fuzzing are still **demo-specific** (hardcoded `/orders`, `alice`/`bob` username logins, unauthenticated fuzzing). See [fix prompt](../prompts/fix-code-audit-blockers.md).

---

## 8.1 — Schemathesis (property-based API tests)

**Build**
1. `uv add schemathesis`
2. `run_schemathesis(service, env, max_examples=50, checks="all")` runs Schemathesis against the loaded
   OpenAPI spec with auth from secret references, as an async job like other runs.
3. Convert its failures into the standard `Failure` model (kind `fuzz`) so grouping and analysis work.
4. Save reproducible cases (the curl command, redacted) in the evidence.

**Test:** add a demo bug, `BUG_500_ON_NEGATIVE_QTY=1` (qty < 0 → 500). Schemathesis must find it.
**Confirm:** "fuzz order-svc on local" → Claude reports the 500 with the input that caused it.

## 8.2 — Contract tests

**Build**
- **HTTP:** compare the OpenAPI spec of consumer expectations against the provider's (e.g. `oasdiff breaking old.yaml new.yaml`)
  in the Phase 6 auto_openapi handler → breaking changes become a `contract` failure group.
- **Events:** AsyncAPI / schema registry compatibility (`BACKWARD` mode). The check runs on AsyncAPI changes found by gitwatch.
- Optional: Pact for consumer-driven contracts between key services.

**Test:** a fixture commit that removes a required field from `order.created` → flagged as breaking for payment-svc.
**Confirm:** a breaking-change commit makes `check_contracts` fail with the consumer named.

## 8.3 — Failure injection (resilience)

**Build**
- `inject_failure(env, container, action, duration)` with action ∈ `stop | pause | restart | network_delay`
  (`network_delay` uses a `tc netem` sidecar or Toxiproxy).
- Scenario-level hook:
  ```yaml
  chaos: { at_step: buy, container: payment-svc, action: stop, duration: 20s }
  expect_after_recovery:
    kafka: [{ topic: order.created, consumed_by: payment-svc, within: 60s }]
    db: [{ source: pg_main, table: payments, op: INSERT }]
  ```
- **Approval-gated**, refused on production, and the container is **always restored** in a finally block (+ a watchdog).

**Test:** stop payment-svc during purchase. After it restarts, the messages are consumed and payments written.
Then with `BUG_DLQ=1` → recovery fails and the DLQ check catches it.
**Confirm:** Claude explains the resilience result (recovered in Xs / lost messages).

## 8.4 — Security checks from OpenAPI

**Build** `run_security_checks(service, env)`:
- **Missing auth:** call each secured endpoint with no or invalid tokens → expect 401/403
- **IDOR:** user A creates a resource, and user B tries to GET, PUT or DELETE it → expect 403/404
- **Mass assignment:** send extra fields such as `role`, `is_admin`, `price` → check they aren't saved
- **Verbose errors:** stack traces or SQL in 4xx/5xx bodies
- Needs 2 test users in the environment's secret refs. Results go in a `security` failure kind.
- Could share the OpenAPI loader with the secops project.

**Test:** demo bug `BUG_IDOR=1` (GET /orders/{id} doesn't check the owner) → detected.
**Confirm:** Claude reports the IDOR with the endpoint and the two-user reproduction.

## 8.5 — More watchers

- **MySQL / MariaDB:** binlog (row format) via `mysql-replication`, or through Debezium (preferred: one CDC path)
- **RabbitMQ**, if a service needs it: queue depth + consumer acks via the management API
- Each new watcher must implement the `Watcher` interface and add rows to the bug-matrix test

## 8.6 — Notifications (optional)

When a run finishes: post the summary + report link to Slack, Telegram or email from the CLI/engine.
The AI analysis link is added once it's written.

---

## Confirm for every extension

- [x] 8.1–8.4 have a known-defect test. Schemathesis finds `BUG_500_ON_NEGATIVE_QTY`. `check_contracts` flags a removed `order.created` field for payment-svc, and gitwatch attaches that finding to `auto_asyncapi` / `auto_openapi` changes. Stopping payment-svc during a purchase recovers; `BUG_DLQ` does not write the payment. `run_security_checks` finds `BUG_IDOR`.
- [x] Failures use kinds `fuzz`, `contract`, and `security`. Fuzz curls are redacted and written to `reports/fuzz`.
- [x] `run_schemathesis`, `check_contracts`, `inject_failure`, and `run_security_checks` are in the redaction leak test.
- [x] `inject_failure` requires `approved_by`, refuses `is_production`, and restores the container in a finally block plus a watchdog. `network_delay` errors when `tc` is missing.
- [x] Tool catalog in `09-build-plan.md` already lists the four tools.
- [x] 8.5 MySQL tails a live 8.0 row binlog. `BUG_NO_MYSQL_INSERT` fails only `mysql_main payments INSERT`. RabbitMQ acks are read from the management API, and `BUG_NO_RABBIT_ACK` fails only `rabbit payments ack`.
- [x] 8.6 writes `reports/notifications/<run_id>.txt` for every finished run. Slack, Telegram, and email are added when `QA_MCP_SLACK_WEBHOOK`, `QA_MCP_TELEGRAM_BOT_TOKEN` plus `QA_MCP_TELEGRAM_CHAT_ID`, or `QA_MCP_SMTP_HOST` plus `QA_MCP_EMAIL_TO` are set. `check_contracts` kind `pact` names a consumer interaction the provider OpenAPI does not offer.
