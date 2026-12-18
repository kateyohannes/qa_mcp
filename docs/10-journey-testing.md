# 10 — Journey testing (multi-hop flows)

## The requirement (2026-12-17)

Once config and routes are defined, tests should follow the **whole journey** on their own. For example,
in an e-commerce API:

1. `POST /orders` → check the `orders` table mutation is correct
2. it publishes an `in_app` event to Kafka → check it was published
3. `notification-svc` consumes it → check it was **consumed**
4. the consumer writes to its DB → check the row exists **and its data is correct**
5. continue with any further hops (other events or services the flow triggers)

## What the code does today (code check at `17a2600`)

| Need | Status | How / gap |
|---|---|---|
| Table mutation after the API call | ✅ | `expect.db` with `match`, correlated by `trace_id` or extracted vars (`{{order_id}}`) |
| Event published | ✅ | `expect.kafka` (+ optional AsyncAPI `schema: true`) |
| Event consumed by a service | ✅ | `consumed_by: <group>`: the committed offset is past the message offset |
| Consumer's DB write exists | ✅ *(if written by hand)* | another `expect.db` row, e.g. `payments INSERT` |
| Consumer's row matches the **event payload** | ❌ | `match` only compares with literals/vars. You can't say "`notifications.user_id` == the event's `user_id`" |
| Causal order (published → consumed → written) | ❌ | all expectations are checked as a flat set in one window, with no order |
| Per-hop timing ("where it broke / was slow") | ❌ | one window per step (max `within`, default 2s). DB-only downstream hops get 2s |
| **Dynamic journeys from config** | ❌ | expectations are written by hand in each scenario. `service-map.flows` are free-text strings used only in analysis evidence. Nothing expands them into checks |
| Follow further hops automatically | ❌ | same reason: no flow graph |
| Correlation safety under concurrency | ⚠️ | `_narrow()` falls back to events **without** a trace_id, so an untraced row from another scenario can match → a possible false pass |

**Verdict:** the code can test this journey **if every hop is written out by hand** in the scenario YAML.
It doesn't yet do it **dynamically** from config, check consumed data against the event, or report hop by hop.

## Proposed design

### 1. Structured flows in the service map (replace the free-text flows)

```yaml
services:
  order-svc:
    routes:
      "POST /orders":
        writes:   [{ source: shop_db, table: orders, op: INSERT, key: { id: "$.response.id" } }]
        publishes: [{ topic: in_app, key: { order_id: "$.response.id" } }]
  notification-svc:
    consumes:
      in_app:
        group: notification-svc
        writes:   [{ source: notif_db, table: notifications, op: INSERT,
                     key:  { order_id: "$.event.order_id" },
                     check: { user_id: "$.event.user_id", channel: "in_app" } }]
        publishes: [{ topic: notification.sent, key: { order_id: "$.event.order_id" } }]
```

- `key` correlates each hop (trace_id first, then the business key)
- `check` compares the written row against the **consumed event payload** (`$.event.*`) or the
  API response/request (`$.response.*`, `$.request.*`)

### 2. Journeys expand automatically

```yaml
- name: place_order
  call: POST /orders
  service: order-svc
  journey: auto          # follow routes → publishes → consumes → writes → publishes ... from the service map
  journey_depth: 5       # hop limit (cycles are detected)
  expect: { status: 201 }
```

The engine builds the graph from the map and expands it hop by hop:
`orders INSERT` → `in_app published` → `consumed by notification-svc` → `notifications INSERT (+ checks)` → `notification.sent` → …

Hand-written `expect` entries still work and override or add to the generated ones.

### 3. Hop-by-hop evaluation

- Each hop starts when the previous one is met. It gets its own timeout (`hop_within`, default 10s).
- Correlation: trace_id → business key from the previous hop (no untraced fallback when concurrent).
- Result = a **journey timeline**:

```
place_order  ✅ orders INSERT (12ms) → ✅ in_app published (40ms) → ✅ consumed by notification-svc (310ms)
             → ❌ notifications INSERT: row found, check failed user_id=17 ≠ event.user_id=42
             → ⏭ notification.sent (skipped: previous hop failed)
```

Analysis (Phase 4 evidence) gets the timeline, so the AI can say exactly which hop broke and why.

### 4. Discovery fills it in

Phase 6 discovery (repo scan + AsyncAPI + DB introspection) proposes `routes` / `consumes` entries as map
patches for human approval, so journeys stay dynamic as the code changes.

## Build steps (Phase 9)

Full guide: [phases/phase-9-journeys.md](phases/phase-9-journeys.md) · Agent prompt: [prompts/phase-9-journey-testing.md](prompts/phase-9-journey-testing.md)


1. Models: `routes`, `consumes.<topic>.writes/publishes`, `key`, `check`; validator (topics published/consumed, no orphans, cycle detection)
2. Journey planner: map + step → ordered hop graph (unit tests on fixture maps, including branching and cycles)
3. Hop evaluator: sequential arm/collect per hop, payload-to-row `check`, strict correlation, per-hop timing
4. Report: journey timeline in JSON/HTML/JUnit (one testcase per hop) + evidence
5. Test bed: add `notification-svc` (consumes `order.created` → writes `notifications` → publishes `notification.sent`)
   with bug switches `BUG_NOTIF_NO_CONSUME`, `BUG_NOTIF_WRONG_USER`, `BUG_NOTIF_NO_PUBLISH`
6. Bug matrix: each switch fails exactly the right hop. Other hops are reported as passed or skipped
7. Migrate the free-text `flows` to structured ones (keep `flows` readable as generated text)
