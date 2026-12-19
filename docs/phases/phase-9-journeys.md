# Phase 9 — Dynamic journey testing (multi-hop flows)

**Goal:** once routes and flows are defined in the service map, one API call is followed
**hop by hop** through the whole system on its own: table mutation → event published → consumed →
the consumer's DB write (checked against the event payload) → the next event → … Each hop is timed,
and the report shows **exactly where the chain broke**.

**Done when:** with `journey: auto` on `POST /orders`, the test bed follows
`orders` → `order.created` → payment-svc and notification-svc → `payments`/`notifications` → `notification.sent`.
Each notification-svc bug switch fails **exactly** the right hop, and later hops are reported as skipped.

Background and gap analysis: [10-journey-testing.md](../10-journey-testing.md).
**Prerequisites:** B2 (policy), B3 (ids/paths) and B4 (allowlists) are ✅ fixed as of `71d6ff4`, so Phase 9 can start. B6/B7 are independent of it.

## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ implemented (2026-12-17 end-to-end fix). Unit-verified; integration tests written, not yet run on the test bed.**
Code: `journey/` (`expr.py`, `planner.py`, `evaluate.py`, `run.py`), `config/models.py` (`WriteSpec`, `PublishSpec`,
`RouteSpec`, `ConsumeSpec`, `Step.journey*`, `Environment.service_map`), `config/validate.py` (`_journey_errors`),
`runner/scenario.py` + `runner/step.py` (`capture`), `reports/render.py` (timeline + JUnit per hop), `store/db.py`
(`journey` column), tools `plan_journey` and `get_journey`, `testbed/demo-services/notification-svc`.
Tests: `tests/unit/test_journey.py` (20), `tests/integration/test_journey.py` (6).

Where the code differs from this guide:
- the bug switch is **`BUG_NOTIF_WRONG_DATA`** (writes `event_id + 1`), because the demo event has no user id. The check is `event_id: "$.event.event_id"`
- `on_consume` (not `on_consume` + `consumes`) drives journeys. A service listing a topic under `consumes` without an `on_consume` entry gets a validator warning
- `$.row.*` = the row from the latest passed db hop at the same level (e.g. a publish checks the row its service just wrote)
- hops carry `broker` (kafka/nats/rabbit). Consume hops check durable acks on NATS and queue-level acks on RabbitMQ. `ConsumeSpec.dlq` works on all three
- `journey_cap` (default 300s, max `QA_MCP_JOURNEY_MAX_CAP`): hops still waiting become `still_running`
- the example map dropped `order-svc consumes payment.completed` (the demo service doesn't consume it)
- added tool `plan_journey(service, call)`, which shows the hops without running anything
- 9.6: k6 ignores `journey`. The post-load journey sample is **not** implemented yet
- 9.7: `propose_map_patch` validates `routes`/`on_consume` through the validator. Discovery doesn't yet *propose* them

---

## Step 9.1 — Service map: structured routes and consumers

Extend `config/models.py` (keep `extra="forbid"`, bump `schema_version` to 2, and accept v1 maps unchanged):

```python
class KeySpec(Strict):            # how a hop finds "its" record or message
    fields: dict[str, str]        # column/field -> expression: "$.response.id" | "$.request.body.qty" | "$.event.order_id" | "{{var}}"

class WriteSpec(Strict):
    source: str; table: str; op: Literal["INSERT", "UPDATE", "DELETE"]
    key: dict[str, str]                       # correlation: column -> expression
    check: dict[str, object] = {}             # data correctness: column -> expression or literal
    within: str = "10s"

class PublishSpec(Strict):
    topic: str                                # kafka topic (or `nats:subject`, `rabbit:queue` later)
    key: dict[str, str] = {}                  # payload field -> expression
    check: dict[str, object] = {}
    within: str = "10s"

class RouteSpec(Strict):
    writes: list[WriteSpec] = []
    publishes: list[PublishSpec] = []

class ConsumeSpec(Strict):
    group: str                                # consumer group that must commit past the message
    within: str = "15s"
    writes: list[WriteSpec] = []
    publishes: list[PublishSpec] = []
    optional: bool = False                    # branch may not happen (e.g. only for some events)
    when: dict[str, object] = {}              # only follow if the event payload matches

class ServiceEntry(Strict):                   # existing fields kept
    ...
    routes: dict[str, RouteSpec] = {}         # "POST /orders" -> RouteSpec
    on_consume: dict[str, ConsumeSpec] = {}   # topic -> ConsumeSpec
```

Expression scopes: `$.request.*`, `$.response.*`, `$.event.*` (the consumed message payload of the
**previous hop**), `$.row.*` (the row written in the previous hop), `{{var}}` (scenario context).

**Validator additions** (`config/validate.py`):
- every `publishes.topic` has at least one `on_consume` (or is marked `external: true`)
- every `on_consume` topic is published somewhere
- `source` exists in at least one environment's connections
- cycle detection (allowed, but `journey_depth` must stop it. Warn)
- expressions parse (JSONPath under a known scope)

**Generate the readable `flows` text** from the structure (`order.created → notification-svc → notification.sent`)
so the Phase 4 analysis keeps working.

## Step 9.2 — Journey planner

`src/qa_mcp/journey/planner.py`

```python
class Hop(BaseModel):
    id: str                     # "h1", "h2" …
    parent: str | None          # hop that must pass first
    kind: Literal["db", "publish", "consume"]
    service: str
    spec: WriteSpec | PublishSpec | ConsumeSpec
    depth: int

def plan(service_map: ServiceMap, service: str, route: str, depth: int) -> list[Hop]: ...
```

- Start from `routes[route]` of the step's service. Its writes and publishes become depth-1 hops.
- For each publish hop: for every service with `on_consume[topic]` → a `consume` hop (parent = the publish),
  then that consumer's writes/publishes as children → recurse until `depth` runs out.
- **Branching:** one topic with two consumers = two child branches, each evaluated on its own.
- **Cycles:** stop when (service, topic) repeats on the path. Record it as `cycle_stopped`.
- The planner is pure (no I/O), so it's easy to unit-test.

## Step 9.3 — Scenario syntax

```yaml
- name: place_order
  call: POST /orders
  service: order-svc
  body: { event_id: "{{ event_id }}", qty: 2 }
  extract: { order_id: $.id }
  journey: auto            # off | auto
  journey_depth: 5
  journey_overrides:       # optional per-hop overrides by "service:topic" or "source.table"
    "notification-svc:order.created": { within: 30s }
  expect: { status: 201 }  # hand-written expectations still run as before
```

`journey: auto` needs `service` set and the route to exist in the map. Otherwise it's a validation error
with a clear message.

## Step 9.4 — Hop evaluator

`src/qa_mcp/journey/evaluate.py`

1. **Arm everything up front** (all sources, topics and groups in the plan) before the HTTP call, so no event is missed.
2. After the call, evaluate hops **in plan order**. A hop starts when its parent is `passed`. Its deadline is
   `parent_passed_at + within`.
3. Per hop kind:
   - **db**: find rows on `source.table` with `op` whose `key` columns equal the rendered key expressions.
     Exactly one match is expected (more than one = `ambiguous` failure). Then apply `check`: each column
     equals its rendered expression. Report every mismatch as `column: actual ≠ expected (expr)`.
   - **publish**: find the message on `topic` whose payload `key` fields match, then apply `check`. Store
     the payload as `$.event` for the child hops.
   - **consume**: the group's committed offset is past **that** message's offset (reuse `kafka.committed` +
     `is_consumed`). Also report the consumer lag at that moment.
4. **Strict correlation:** match by `trace_id` when both sides have one, otherwise by **key fields only**.
   **Never** fall back to "any untraced event" (fixes the `_narrow()` false-pass risk). With no key and no
   trace, the plan validation fails.
5. Hop status: `passed`, `failed` (with reason), `timeout`, `skipped` (parent failed), or `not_applicable`
   (`when` didn't match / optional branch didn't happen).
6. Store each hop's `started_at`, `matched_at`, `latency_ms` (from the HTTP call) and `hop_latency_ms` (from the parent).

## Step 9.5 — Results, reports, analysis

- `StepResult.journey: list[HopResult]` (stored as JSON in `step_results`).
- **JUnit:** one testcase per hop (`place_order › notification-svc consume order.created`).
- **HTML:** a journey timeline per step (✅ / ❌ / ⏭, with latencies).
- **Evidence (Phase 4):** for the first failed hop: expected key/check vs actual rows or messages, near misses,
  the consumer's logs in the hop window, and the consumer lag.
- **Grouping signature** includes the failed hop id + reason, so "notification-svc wrote the wrong user_id" groups on its own.
- New tool: `get_journey(run_id, scenario, step)` returns the timeline (bounded).
- The `analyze_run` prompt is updated: "for journey failures, name the **first failed hop**, the service that
  owns it, and the mismatch".

## Step 9.6 — Load tests

During k6 runs, journeys are **off** (too much volume). After the load, the Phase 5 post-load sanity
sample runs with `journey: auto` to catch async breakage (lag, lost messages).

## Step 9.7 — Discovery integration

Phase 6 `propose_map_patch` can now propose `routes` / `on_consume` entries:
- `routes` from the OpenAPI + repo scan (repository writes and producer calls inside the handler)
- `on_consume` from AsyncAPI + `@KafkaListener` hunks + DB introspection
The human approves, as always (B1 approval flow).

## Step 9.8 — Test bed: notification-svc

Add `testbed/demo-services/notification-svc` (FastAPI + kafka-python-ng + Postgres `notif` schema or DB):
- consumes `order.created` (group `notification-svc`), writes `notifications(order_id, user_id, channel, trace_id)`,
  publishes `notification.sent {order_id, channel}`
- bug switches:

| Switch | Effect | Must fail hop |
|---|---|---|
| `BUG_NOTIF_NO_CONSUME=1` | doesn't consume | `notification-svc consume order.created` (then its children are skipped) |
| `BUG_NOTIF_WRONG_DATA=1` | writes `event_id + 1` | `notifications INSERT` **check** `user_id` |
| `BUG_NOTIF_NO_PUBLISH=1` | writes but doesn't publish | `publish notification.sent` |
| `BUG_NOTIF_SLOW_MS=20000` | delays consumption | `consume` **timeout** (within 15s) |

Update `examples/service-map.yaml` to schema v2 with routes and `on_consume` for order-svc, payment-svc and notification-svc.
Add `examples/scenarios/order_journey.yaml` using `journey: auto`.

---

## Testing

**Unit** (`tests/unit/test_journey_*.py`)
- planner: linear chain, fan-out (2 consumers), a cycle stops with `cycle_stopped`, depth limit, `optional`/`when`
- model and validator: v1 maps still load. Orphan topic → error. A bad expression → error with its path
- evaluator with fixture events: pass, key mismatch, check mismatch (message names column, actual, expected),
  ambiguous match, timeout, skipped children, `not_applicable`
- **strict correlation:** an untraced event from another scenario with different keys must **not** match
- expressions: `$.event.*` resolves from the parent publish hop, `$.row.*` from the parent db hop

**Integration (test bed)**
- healthy: `order_journey` → every hop passes. The timeline has latencies for 6+ hops across 3 services
- bug matrix: each `BUG_NOTIF_*` row fails **exactly** the expected hop. Its descendants are `skipped`,
  sibling branches (payment-svc) still `passed`
- concurrency: 50 parallel `order_journey` runs → zero cross-matched hops
- existing scenarios with hand-written `expect` behave exactly as before

## Confirm (checklist)

- [ ] `journey: auto` on `POST /orders` follows the full chain from the map alone (no hand-written hop expectations)
- [ ] All 4 notification bug switches fail the right hop, with a clear mismatch message
- [ ] No false passes under 50× concurrency
- [ ] JUnit shows one testcase per hop. HTML shows the timeline
- [ ] In Claude: "run order_journey with BUG_NOTIF_WRONG_DATA and analyze" → names notification-svc,
      the `notifications` insert and the `user_id` mismatch, with evidence
- [ ] Leak test and policy registry test extended to the new tool(s)
- [ ] Docs updated (`10-journey-testing.md` status, this file's status block, `05-ai-role.md` service map example)
- [ ] Commit: `phase-9: dynamic journey testing`
