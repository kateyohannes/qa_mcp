# Prompt: build Phase 9 — dynamic journey testing

> **Status (2026-12-17 end-to-end fix):** implemented in the working tree (see `docs/AUDIT.md`, last section). Remaining: run the integration tests on the test bed, then the human tasks.
>
> Paste everything below the line into your coding agent at the repo root, or tell it:
> "Read and follow `docs/prompts/phase-9-journey-testing.md`."
> **Precondition:** the audit blockers in `docs/prompts/fix-code-audit-blockers.md` are done (at least B2, B3, B4).
> If they aren't, stop and say so. **Status at `71d6ff4`: B2, B3, B4 are fixed, so you can start.**

---

## Role and context

You are extending **qa-mcp** (Python 3.12, mcp 2.3 `MCPServer`). It runs deterministic QA across
multi-service systems: HTTP steps + side-effect watchers (DB, Kafka, Redis, NATS, RabbitMQ, Docker logs).

**The user's requirement, in their words:** once the config and routes are defined, tests run
**dynamically**. For example, in an e-commerce API: when `POST /orders` is called, check the `orders` table
mutation is correct. Then check it published an event (e.g. `in_app` on Kafka), that the notification
service **consumed** it, and that the consumed data was **written to its DB correctly**. Then continue with
any further journeys that follow.

Read first, in this order:
1. `docs/10-journey-testing.md`: what works today and the gaps (the gap table is the spec for what to fix)
2. `docs/phases/phase-9-journeys.md`: **the build guide. Follow its steps 9.1–9.8, tests and checklist**
3. `src/qa_mcp/runner/side_effects.py` (arm/collect/evaluate, `_narrow`, `_message_consumed`),
   `src/qa_mcp/watchers/hub.py`, `watchers/kafka.py`, `config/models.py`, `config/validate.py`,
   `analysis/evidence.py`, `analysis/grouping.py`, `reports/render.py`
4. `examples/service-map.yaml`, `examples/scenarios/ticket_purchase.yaml`, `testbed/`

## Ground rules

- Follow the guide's step order: **9.1 → 9.2 → 9.3 → 9.4 → 9.8 → 9.5 → 9.6 → 9.7** (the test bed comes
  before reporting, so integration tests can drive the reporting work). **One commit per step:** `feat(phase-9.N): ...`.
- **Write the failing tests first**, show them failing, then implement.
- **Backward compatible:** existing scenarios, v1 service maps and hand-written `expect` must behave exactly
  as before. The existing unit and integration suites must stay green. Don't edit existing tests to make them pass.
- **The planner is pure** (no I/O). The evaluator reuses the existing watchers, hub, `kafka.committed` and
  `is_consumed`. Don't duplicate watcher code.
- **Strict correlation in journeys:** match by trace_id when both sides have one, otherwise by key fields
  only. **Never** fall back to untraced events. Leave the legacy `_narrow()` behaviour unchanged for
  non-journey expectations, but add a note in `docs/AUDIT.md` recommending it be tightened later.
- Every new MCP tool must: be wrapped in `guarded`, appear in the B2 policy table (`policy.TOOL_ACTIONS`),
  be added to the secret leak test, and return bounded output.
- No real secrets anywhere. Use secret refs.
- If something in the guide turns out wrong in practice (library behaviour, Kafka semantics), do the
  correct thing, and record it in `docs/AUDIT.md` under "2026-12-xx: Phase 9" and in the guide's status block.

## What to build (summary; details are in the guide)

1. **Models (9.1):** `KeySpec`/`WriteSpec`/`PublishSpec`/`RouteSpec`/`ConsumeSpec`. `ServiceEntry.routes` and
   `ServiceEntry.on_consume`. `schema_version: 2` (v1 still loads). Validator: orphan topics, unknown sources,
   cycles (warn), expression parsing. Generate the `flows` text from the structure. Re-export `schemas/*.json`.
2. **Planner (9.2):** `journey/planner.py::plan(map, service, route, depth) -> list[Hop]` with fan-out,
   cycle stop (`cycle_stopped`), depth limit, and `optional`/`when`.
3. **Scenario syntax (9.3):** `journey: off|auto`, `journey_depth`, `journey_overrides`. Clear validation errors.
4. **Evaluator (9.4):** arm everything before the call. Hops are evaluated in order, each with its own deadline
   from when its parent passed. db/publish/consume semantics. `check` with column-level mismatch messages.
   `ambiguous` on more than one match. Statuses: passed/failed/timeout/skipped/not_applicable. Latencies recorded.
   Expression scopes: `$.request`, `$.response`, `$.event`, `$.row`, `{{var}}`.
5. **Test bed (9.8):** `notification-svc` with 4 bug switches (`BUG_NOTIF_NO_CONSUME`, `BUG_NOTIF_WRONG_DATA`,
   `BUG_NOTIF_NO_PUBLISH`, `BUG_NOTIF_SLOW_MS`). Its own table with a `trace_id` column. Added to compose,
   `seed.sh` and the watcher config. Service map v2 for order-svc / payment-svc / notification-svc.
   `examples/scenarios/order_journey.yaml`.
6. **Results and analysis (9.5):** `StepResult.journey` persisted. JUnit testcase per hop. HTML timeline.
   Evidence for the first failed hop. Grouping signature includes hop id + reason. Tool `get_journey`.
   `analyze_run` prompt updated.
7. **Load (9.6):** journeys off during k6, on for the post-load sanity sample.
8. **Discovery (9.7):** `propose_map_patch` accepts and validates `routes` / `on_consume` patches (approval via the B1 flow).

## Required tests

- Unit: everything listed under "Testing → Unit" in the guide, plus:
  - golden test: the planner output for `examples/service-map.yaml` v2 matches a checked-in expected hop list
  - backward-compat test: every existing example scenario and the v1 map validate and plan nothing
    when `journey` isn't set
- Integration: the healthy journey, the full bug matrix rows for the 4 new switches (exact hop fails,
  descendants skipped, the sibling payment-svc branch passes), and 50× concurrent `order_journey` with zero
  cross-matches.

## Full check (before every commit and at the end)

```bash
uv run ruff check . && uv run ruff format --check .
uv run mypy
uv run pytest -m "not integration" -q
docker compose -f testbed/docker-compose.yml up -d --build && ./testbed/seed.sh
uv run pytest -m integration -q
```

## Definition of done

- [ ] Every checklist item in `docs/phases/phase-9-journeys.md` → **Confirm** is ticked, with evidence
- [ ] The full check is green. Paste the last output in the final summary
- [ ] Update the docs:
  - `phase-9-journeys.md` status block → done, plus any deviations
  - `10-journey-testing.md` gap table → updated statuses
  - `05-ai-role.md` service map example → v2
  - `phases/README.md` bug matrix
  - `docs/AUDIT.md` Phase 9 section
  - `README.md` status line
- [ ] No existing test weakened. Backward compatibility proven by tests

## Human tasks (don't attempt; list them in the final summary)

1. In Claude: "run order_journey with BUG_NOTIF_WRONG_DATA on and analyze it". Check the answer names
   notification-svc, the `notifications` insert and the `user_id` mismatch. Record it in `docs/evals/phase-9.md`
2. Write `routes` / `on_consume` for one **real** flow (e.g. the e-commerce order → in_app notification) and run it on staging

## Final summary format

1. Table: step → commit → tests added → status
2. Design decisions and deviations from the guide
3. Full check output
4. Remaining human tasks
