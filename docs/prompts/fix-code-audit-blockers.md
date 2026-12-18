# Prompt: fix the 2026-12-17 code audit blockers

> **Status (2026-12-17 end-to-end fix):** implemented in the working tree (see `docs/AUDIT.md`, last section). Remaining: run the integration tests on the test bed, then the human tasks.
>
> **Progress:** B1–B7 and H1–H4 are in the working tree at version 0.2.0. Tool results no longer include the approval code.
> Still human: the 24-hour soak, three Jenkins nights, the real ticketing eval, the Claude Code deny rule, and the release tags.
> Debezium Connect is the `cdc` profile. A purchase scenario does not yet assert `pg_cdc`, and there is no `@pytest.mark.oracle` test.
>
> **Progress at `070185d` (v0.2.0):** all items done except **B6 CDC end to end**. Remaining work:
> register a Debezium Postgres connector in `seed.sh` (cdc profile), add an integration test that asserts `orders INSERT`
> through a `cdc` connection, and add the Oracle Debezium connector config + an `oracle`-marked test. Also make
> `apply_map_patch` fail fast for an unknown `patch_id`.
>
> Paste everything below the line into your coding agent (e.g. Claude Code) at the repo root,
> or tell it: "Read and follow `docs/prompts/fix-code-audit-blockers.md`."

---

## Role and context

You are working on **qa-mcp**, a Python 3.12 MCP server (official `mcp` 2.3, `MCPServer`) that runs
deterministic QA across multi-service systems. Read these first:

1. `docs/AUDIT.md`, especially the section **"2026-12-17: code audit (implementation phases 0–8)"**,
   which defines blockers **B1–B7** and the hygiene items
2. `docs/05-ai-role.md`: the AI discovers and analyzes, the MCP executes, and **a human approves**
3. `docs/phases/phase-7-scale-hardening.md` §7.6 (safety) and §7.1–7.2 (queue/workers)
4. `src/qa_mcp/server.py`, `src/qa_mcp/secrets/guard.py`, `src/qa_mcp/paths.py`, `src/qa_mcp/engine/`

Your job is to fix B1–B7 and the hygiene items, each with tests, without breaking existing behaviour.

## Ground rules

- **Work in this order:** H1 → B3 → B4 → B2 → B1 → B5 → B7 → B6 → H2–H4. Make **one commit per item**
  (`fix(B3): ...`). Run the full check (bottom of this file) before each commit.
- **Write the failing test first**, show it failing, then fix.
- **Never weaken, skip or delete an existing test** to get green. If an existing test encodes the
  insecure behaviour, change it and explain why in the commit message.
- **Never put real secret values** in code, tests, fixtures or docs. Use secret references.
- **Don't fake checklist items.** You can't do the 24h soak, the Jenkins nights, a real ticketing
  flow, or release tags. Leave those for the human (see "Human tasks").
- If a fix needs a design choice not covered here, pick the safer option, write it down in
  `docs/AUDIT.md`, and carry on.
- When done, update `docs/AUDIT.md` (add a "Fixed" column/status to the blocker table plus a short
  section per fix) and the status line in `README.md`.

---

## H1 — Make the unit tests independent of the environment (do first)

**Problem:** 6 unit tests fail without a running Redis (`QA_MCP_QUEUE` defaults to `redis`). The k6 test
fails when k6 isn't installed.

**Do:**
1. Add `tests/conftest.py` with an autouse fixture that sets `QA_MCP_QUEUE=memory`, `QA_MCP_AUDIT` and
   the reports root to `tmp_path` for **non-integration** tests. Integration tests keep their real settings.
2. Mark tests that need the k6 binary with
   `pytest.mark.skipif(shutil.which("k6") is None, reason="k6 not installed")`.
3. Make the reports root configurable (`QA_MCP_REPORTS`, default `<project_root>/reports`) through one
   helper, `qa_mcp.paths.reports_root()`. Use it everywhere `project_root() / "reports"` appears today
   (grep for it). B3 builds on this helper.

**Accept:** with no Redis and no k6, `uv run pytest -m "not integration"` is fully green (k6 tests skipped).
The tests no longer write into the real `reports/`.

---

## B3 — Path traversal through run_id / group_id

**Problem:** `run_id` and `group_id` are joined straight into filesystem paths
(`analysis/evidence.py::write_analysis`, `perf/runner.py::read_perf`, groups/evidence readers, report
resources). `write_report("../../somewhere", md)` writes outside `reports/`.

**Do:**
1. Add `src/qa_mcp/ids.py`:
   - `RUN_ID = re.compile(r"^[0-9a-f]{32}$")` (match what the engine actually generates; check `uuid4().hex`)
   - a group ID pattern that matches the real format from `analysis/grouping.py`
   - `validate_run_id(s) -> str` and `validate_group_id(s) -> str`, which raise `ValueError("invalid run_id")`
2. Add `qa_mcp.paths.run_dir(run_id) -> Path`: validates the ID, builds `reports_root() / run_id`, calls
   `.resolve()`, and asserts `is_relative_to(reports_root().resolve())`. Do the same for any
   `evidence/<file>` path built from a group ID.
3. Replace **every** `reports_root() / <id>` construction with these helpers. Grep for `"reports"` and
   `/ run_id` to find them all, including the MCP resources `report_summary` / `report_analysis`.
4. Also reject any other tool argument that becomes a filename (`perf` file names, `fuzz/<service>.json`):
   `service` must match `^[a-z0-9][a-z0-9_-]{0,63}$`.

**Tests (`tests/unit/test_ids_paths.py`):** for every tool that takes `run_id`, `group_id` or `service`,
call it with `"../x"`, `"/etc/passwd"`, `"..%2f"`, `"a" * 33` and an empty string. Each must return
`{"ok": False, ...}` (through `guarded`), and **no file is created outside the tmp reports root**
(check the directory tree before and after).

---

## B4 — Environment and scenario allowlist bypass

**Problem:** `paths.resolve_named_file` returns any existing file path, so `load_environment("/tmp/evil.yaml")`
works. The docs say environments come only from `environments/`.

**Do:**
1. `load_environment(name)`: `name` must match `^[a-z0-9][a-z0-9_-]{0,63}$`. Look it up **only** in
   `environments/<name>.yaml`, plus `examples/environments/<name>.yaml` **only if** `QA_MCP_ALLOW_EXAMPLES=1`
   (default on in dev and tests, documented as off for real deployments). No absolute or relative paths.
2. `load_scenario`, suites, load profiles: accept either a name or a relative path. The resolved path must
   be inside an allowed root (`scenarios/`, `examples/scenarios/`, `suites/`, `load/`), checked with
   `resolve()` + `is_relative_to`. Reject absolute paths and `..`.
3. `load_openapi(service, source)` / `load_asyncapi`: `source` must be either a URL whose
   scheme+host+port equals one of the configured environments' `base_urls`, or a file inside the project
   (same `is_relative_to` check). Otherwise refuse. This prevents the AI using the tool to read arbitrary
   local files or reach arbitrary hosts.
4. `scan_repo(repo, ...)`: `repo` must be a key in the service map `repos:` section. Refuse raw paths.
   `get_changes_for_review` / `propose_map_patch`: `map_path` restricted to allowed roots in the same way.

**Tests:** absolute path, `../`, symlink escape (create a symlink in tmp that points outside), URL to an
unlisted host, `file:///etc/passwd` → all refused. Valid names keep working (the existing tests stay green).

---

## B2 — One policy check for every tool that touches a target system

**Problem:** only `start_run` and `run_load_test` check `is_production`. `run_step`, `run_scenario`,
`run_schemathesis` and `run_security_checks` can send mutating requests to production.

**Do:**
1. Add `src/qa_mcp/policy.py`:
   ```python
   class Action(StrEnum):
       INTROSPECT = "introspect"      # list_containers, list_topics, describe_schema, list_vault_paths, check_drift, docker_*
       READ_REQUESTS = "read"         # scenarios/steps that are GET-only
       WRITE_REQUESTS = "write"       # any non-GET step
       FUZZ = "fuzz"; SECURITY = "security"; LOAD = "load"; CHAOS = "chaos"
   def require(env: Environment, action: Action, *, detail: str = "") -> None: ...
   ```
   Rules:
   - production: only `INTROSPECT` and `READ_REQUESTS`, and `READ_REQUESTS` only if the environment sets
     `allow_production_reads: true` (a new field, default `false`)
   - `LOAD` also needs `allow_load`
   - `CHAOS` also needs `allow_chaos: true` (a new field, default `false`)
   - everything else is allowed on non-production environments
2. Add a helper `scenario_action(scenario) -> Action`: `READ_REQUESTS` if every step **and teardown**
   step is GET, otherwise `WRITE_REQUESTS`.
3. Call `policy.require` at the top of **every** tool that takes an `env`, and inside the engine and worker
   paths (`Engine.start`, `start_load`, the worker's `run_queued`), so the CLI and workers are covered
   too. Replace `Engine._refuse_production` and the guard in `perf/runner.py` with the shared policy.
4. Add a **registry test** that lists every registered MCP tool (from the `MCPServer` instance) and
   checks each one against a table in `policy.py` (`TOOL_ACTIONS: dict[str, Action | None]`, where `None`
   means it doesn't touch a target). **A new tool that isn't in the table fails the test.**

**Tests (`tests/unit/test_policy.py`):** a production environment fixture, parametrized over every tool in
`TOOL_ACTIONS` with a non-`None` action other than introspect → refused with a clear message.
A GET-only scenario on production with `allow_production_reads: true` → allowed. A POST step → refused.
The CLI `run` against production with a write suite exits 2 with the same message.

---

## B1 — Approvals must come from a human, not from tool arguments

**Problem:** `set_baseline(approved_by=...)`, `apply_map_patch(approved_by=..., confirm=True)` and
`inject_failure(approved_by=...)` take the approval as a tool argument, so the AI can approve itself.

**Target design: request → human approves outside the AI → execute.**

1. Add `src/qa_mcp/approvals.py` with a store table
   `approvals(id, action, target_json, requested_at, expires_at, status, approved_by, approved_at, nonce)`.
   - `request(action, target) -> Approval`: creates a pending record (expires after 15 min) with a random
     human-readable code (e.g. `7F3-K9Q`).
   - `consume(id, action, target) -> Approval`: succeeds only if the status is approved, it hasn't
     expired, and the action+target match exactly. Then it's marked used (**single use**).
2. Change the three tools:
   - **Remove** the `approved_by` and `confirm` parameters.
   - First call → returns `{"status": "approval_required", "approval_id", "code", "how": "..."}`.
   - The approval happens in one of two ways:
     a. **MCP elicitation (preferred):** if the connected client supports elicitation, the tool asks the
        user directly through the MCP 2.x elicitation API on the request context (check the exact name in
        the installed `mcp` package, `ctx.elicit` or similar). The message shows the action and target, and
        approval sets `approved_by` from the client identity or the response. Then it executes in the same call.
     b. **CLI fallback:** the human runs `qa-mcp-cli approve <approval_id>`. This prints the action and
        target and requires **interactive** confirmation: it must type the code, and it refuses when stdin
        isn't a TTY. It records `approved_by` from the OS user. After that the AI calls the tool again
        with `approval_id=<id>` (the only new parameter).
3. The MCP server must have **no tool that approves anything.**
4. Document in `docs/05-ai-role.md` and `README.md`: for Claude Code users, add a permission **deny** rule
   for `Bash(qa-mcp-cli approve:*)` so the agent can't run the approval command itself
   (an in-process gate can't stop an agent that has a shell; the deny rule closes that gap).

**Tests (`tests/unit/test_approvals.py`):** a call without approval → `approval_required` and nothing
executed. Approved → executes once. Reuse → refused. Expired → refused. An approval for patch A used for
patch B → refused. `approve` with non-TTY stdin → exit 2. The registry test asserts that no tool
signature contains `approved_by` or `confirm`.

---

## B5 — External workers never receive engine jobs

**Problem:** `Engine.start` queues to Redis stream `qa:jobs:<run_id>`, but `qa-worker` reads `qa:jobs`.
The scale-out in Phase 7 doesn't work.

**Do:**
1. Use **one** stream, `qa:jobs`, with consumer group `qa-workers`. Each message carries `run_id`,
   `scenario_path`, `index` and `attempt`.
2. Modes:
   - `QA_MCP_EXECUTION=embedded` (default for dev): the MCP process starts its own in-process consumers
     on the same stream/group (memory queue stays available through `QA_MCP_QUEUE=memory`).
   - `QA_MCP_EXECUTION=external`: the MCP process only enqueues. `qa-worker` containers consume.
3. Completion: `run_status` and completion come from the **store** (scenario results counted against the
   expected total), not from `queue.join()`, so it works whichever process ran the jobs. The engine
   finalizes the run (reports, status) when `done == total`, or a worker does it with an atomic
   "last result finalizes" update in the store.
4. Cancel: workers check `qa:cancel:<run_id>` before each scenario and between steps. Teardown still runs.
5. Keep idempotency (the store check before running a reclaimed job) and `XAUTOCLAIM` reclaim.
6. Fix `deploy/docker-compose.yml` and the Phase 7 docs to match.

**Tests (integration, Redis needed):** start the engine in `external` mode plus **2 separate `qa-worker`
subprocesses**, then run a 50-scenario suite → completes, reports are written, no duplicates. Kill one
worker in the middle → the job is reclaimed and the run completes. Unit test with a fake Redis (or the
memory queue) for the finalize-once logic.

---

## B7 — Security checks and fuzzing only work on the demo app

**Problem:** `ext/security.py` hardcodes `POST /orders`, `/auth/login` with only a username, and
`alice`/`bob`. `ext/fuzz.py` assumes `<base>/openapi.json` and sends no auth.

**Do:**
1. Add an optional `security` section to `Environment` (pydantic, `extra="forbid"`):
   ```yaml
   security:
     users:
       a: { login: { call: "POST /auth/login", body: { username: "{{secret:user_a}}", password: "{{secret:pass_a}}" }, extract: "$.access_token" } }
       b: { token: "vault:kv/qa/users#b_token" }          # or a static token reference
     auth_header: "Authorization: Bearer {token}"
     idor_resources:
       - { create: "POST /orders", body: { event_id: 42, qty: 1 }, id_path: "$.id",
           read: "GET /orders/{id}", update: "PUT /orders/{id}", delete: "DELETE /orders/{id}" }
     mass_assignment_fields: [role, is_admin, price]
   ```
2. Rewrite `run_security_checks(service, env)`:
   - **missing/invalid auth:** for every endpoint in the **loaded OpenAPI spec** that has a `security`
     requirement → call without a token and with a garbage token → expect 401/403. GET only on
     environments where B2 allows only reads.
   - **IDOR:** only from `idor_resources` (never guessed).
   - **Mass assignment:** POST/PUT bodies from the spec examples + the configured extra fields, then read
     back and check those fields weren't saved.
   - **Verbose errors:** check every response body.
   - Requires `Action.SECURITY` (B2). Tokens come only through the secret resolver (so they're redacted).
3. `run_schemathesis`: the spec comes from the registry (`load_openapi` / the service map `openapi:` field),
   not a guessed URL. The auth header comes from `security.users.a`. The base URL comes from the
   environment. Requires `Action.FUZZ`.
4. Move the current demo-specific values into `examples/environments/local.yaml` under `security:`.

**Tests:** the existing test bed bug tests (`BUG_IDOR`, `BUG_500_ON_NEGATIVE_QTY`) still pass using **only**
the config. A unit test with a fake OpenAPI spec of 3 secured endpoints → 3 missing-auth probes made (respx).
No `security:` section → clear "not configured" result, not a crash. The secret leak test is extended to cover these tools.

---

## B6 — Real Oracle CDC through Debezium, and NATS JetStream consumed check

**Problem:** `watchers/oracle.py` polls a trigger table (`qa_cdc`). That isn't LogMiner or Debezium, and the
target stack's primary database is Oracle. `watchers/nats.py` only does a core subscribe, with no
"consumed by" check.

**Do (CDC):**
1. Add a connection kind `cdc` to the config:
   ```yaml
   pg_cdc: { kind: cdc, url: "redpanda:9092", options: { topic_prefix: cdc, format: debezium } }
   ```
   An expectation like `db: [{source: pg_cdc, table: APP.ORDERS, op: INSERT}]` maps to topic
   `<prefix>.<schema>.<table>`.
2. Implement `watchers/cdc.py` on top of the existing Kafka consumer + `parse_debezium`. Arm and collect by
   offsets. `trace_id` comes from a column if configured (`options.trace_column`).
3. Test bed: add **Kafka Connect with Debezium** (`quay.io/debezium/connect` pinned version) and register a
   **Debezium Postgres connector** against the test bed Postgres (light, runs everywhere). Integration test:
   the purchase scenario asserts `orders INSERT` through `pg_cdc` and passes. Bug matrix rows still pass.
4. Oracle: add an **optional** compose profile `oracle` (`gvenzl/oracle-free`, pinned, arm64-capable) with
   archivelog + supplemental logging setup scripts, plus a Debezium Oracle connector config (the Oracle JDBC
   driver mounted into Connect). Integration test marked `@pytest.mark.oracle`, skipped unless
   `QA_MCP_ORACLE=1`. Keep the trigger-poll watcher, but rename the kind to `oracle_poll`, mark it
   "dev fallback only" in docs, and make `validate_service_map` warn when it's used.

**Do (NATS):**
1. `watchers/nats.py`: JetStream. Arm records the stream's last sequence. Collect reads messages after it.
   **consumed_by:** `js.consumer_info(stream, durable)` with `ack_floor.stream_seq >= msg_seq` and
   `num_pending` reported. Polls within the `within` window, like Kafka.
2. Expectation model: `nats: [{subject, stream, consumed_by, within, match}]`.
3. Test bed: a small JetStream publisher/consumer in a demo service (or a test fixture process) with a
   `BUG_NATS_NO_ACK` switch. Add a bug matrix row.

---

## H2 — Lint and format

`uv run ruff check . --fix && uv run ruff format .`. Fix `reports/render.py:23` E501 properly (split the
template string). Exclude `docs/` from ruff format if it reformats Markdown code examples. The pre-commit
hooks must pass.

## H3 — Reports retention

`qa-mcp-cli prune --keep-days 14 --keep-last 50 [--dry-run]`. It never deletes a run referenced by a perf
baseline, an un-applied pending map patch, or a run whose status is queued/running. Also prune `audit.jsonl`
by rotation (`audit-YYYYMMDD.jsonl`, keep 30 days). Unit test with a fake reports tree.

## H4 — Version

Bump `pyproject.toml` to `0.2.0`, with a `CHANGELOG.md` entry listing B1–B7 + H1–H4. **Don't create git
tags.** That's a human release step.

---

## Full check (run before every commit and at the end)

```bash
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest -m "not integration" -q                    # must pass with NO Redis / k6 running
docker compose -f testbed/docker-compose.yml up -d && ./testbed/seed.sh
uv run pytest -m integration -q                          # full test bed
QA_MCP_ORACLE=1 uv run pytest -m oracle -q               # only if the oracle profile is up
```

## Definition of done

- [ ] B1–B7 and H1–H4 fixed, each in its own commit, each with tests that failed before the fix
- [ ] The full check is green, and the output of the last run is pasted into the final summary
- [ ] The registry tests pass: every tool is classified in the policy, and no tool takes `approved_by`/`confirm`
- [ ] `docs/AUDIT.md` updated: blocker table with status + a short section per fix, including any design choices made
- [ ] `README.md` status line updated (don't claim v1.0. The human tasks below are still open)
- [ ] Phase docs touched by the changes updated (`05`, `phase-7`, `phase-8`, `phase-3`, `START-HERE`)

## Human tasks (don't attempt; list them as remaining in the final summary)

1. Phase 4: run the analysis eval against the **real** ticketing purchase flow and record it in `docs/evals/phase-4.md`
2. Phase 7: 24h soak (`qa-mcp-cli soak`) → `docs/evals/soak.png`, and 3 unattended Jenkins nights
3. Add the Claude Code deny rule for `qa-mcp-cli approve`
4. Review, then tag `v0.1.0-mvp` / `v1.0.0`

## Final summary format

1. A table: item → commit → tests added → status
2. Any design decisions you made, and why
3. Full check output (last run)
4. Remaining human tasks
