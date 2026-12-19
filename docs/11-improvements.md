# 11 — Suggested improvements (after `a36d048`, 2026-12-17)

Ordered by value. "Now" items reduce risk in what already exists; "Next" items extend it.

## Now: make what exists trustworthy

1. **Run and automate the integration suite.** About 30% of the newest code (journeys on the test bed, CDC via
   Debezium, external workers) is unit-verified only. Add a nightly CI job (Jenkins or GitHub Actions) that starts the
   test bed with `--profile cdc`, runs `pytest -m integration`, and publishes the JUnit results. Until this is green, treat
   journeys and CDC as beta.
2. **Ring-buffer eviction can look like a timeout.** Watchers keep the last 10k events. Under 1000+ concurrent scenarios
   an event can be evicted before collect, which shows up as a false `timeout`. Make the size configurable per
   watcher, count evictions (Prometheus), and report "evicted" instead of "timeout" when the cursor's seq fell out.
3. **Use CDC everywhere outside the test bed.** The Postgres audit-trigger mode needs DDL on the target DB. For shared
   or real environments, default `db` sources to `cdc` (Debezium) and let `validate_service_map` warn when a non-test
   environment uses trigger mode.
4. **Automated AI-analysis evals.** Turn `docs/evals/` into a test: inject each bug switch → run → `analyze_run` →
   assert the report names the right service and hop. This catches regressions in evidence and prompts, which are
   currently checked by hand.

## Next: extend journeys

5. **Negative journeys ("must not happen").** For a 409 sold-out or 422, assert that **no** `orders` row and **no**
   `order.created` message appear (e.g. `journey: auto` + `expect_none: true` per route outcome, or route specs keyed by
   status: `"POST /orders 409": {forbids: [...]}`). Right now a failed request just skips the hops.
6. **State transitions and eventual consistency.** Journeys check INSERTs well. Add `UPDATE` hops with
   `from`/`to` (e.g. `orders.status: created → paid` after `payment.completed`), and an API `poll` hop
   (`GET /orders/{id}` until `status == paid`, within N seconds) for what clients actually see.
7. **Non-HTTP entry points.** USSD and batch flows often start from a message or a scheduled job, not an HTTP call. Let a
   journey start from `publish: {topic, payload}` or `trigger: {container, command}`, so the same hop checks cover them.
8. **Avro / Protobuf + Schema Registry.** Kafka payloads are parsed as JSON only. Enterprise Kafka (as in the
   CBE stack) often uses Avro with a schema registry. Add a decoder per connection (`options.format: avro`,
   `registry_url`), so `key`/`check` work on those payloads too.
9. **Learn journeys from traces.** Once services export OpenTelemetry spans, read real traces from Jaeger/Tempo and
   *propose* `routes`/`on_consume` patches from the observed call graph (human-approved via the B1 flow). This is the
   strongest way to keep 31 services' maps current, and it completes Phase 9.7.
10. **Journey under load (Phase 9.6).** After a k6 run, sample N journeys and report per-hop p95 latency and consumer
    lag, to find which hop degrades first under load.

## Done after this list was written

- Claude Code limits (2026-12-17): long runs now wait in one call (`wait_for_run`, `start_run(wait_seconds)`), the
  folder limit is lifted by `QA_MCP_CONFIG_ROOTS`, Redis is optional locally (`QA_MCP_QUEUE=auto`), and the deny
  rules ship in `.claude/settings.json`.

## Smaller polish

- CLI: `qa-mcp-cli journey plan|run <scenario>` for Jenkins and local debugging without the AI.
- Pre-commit hook: `validate_service_map` + `validate_scenario` on changed YAML.
- Test-data cleanup for downstream tables (`notifications`, `payments`) created by journeys: teardown hooks or a namespaced prefix.
- `get_journey` returns `first_failed`. Also surface it in `get_run_summary`, so the AI sees the broken hop without an extra call.
