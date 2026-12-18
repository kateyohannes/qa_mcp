# Phase 4 — MVP: real flow and AI analysis tools (week 8)

**Goal:** one **real** flow end to end (e.g. ticketing purchase), plus the tools that let the AI
find root causes from prepared evidence. **This phase is the MVP.**

**Done when:** you inject a bug into the real flow, run the suite, and Claude's report names the
failing service and the likely cause.


## Implementation status (code check at `17a2600`, 2026-12-17)

**Status: ⚠️ done on the demo; real flow not done.** Code: `analysis/evidence.py`, `analysis/grouping.py`, `analysis/flaky.py`, prompts in `server.py`. Eval: `docs/evals/phase-4.md`.

Where the code differs: demo services propagate `traceparent` but don't export OTLP spans, so the evidence `trace` is usually null. order-svc gained 422 (qty < 1), 409 (sold out) and `Idempotency-Key` replay.

Open:
- **Human task:** run the eval against the **real** ticketing purchase flow (Step 4.1). The current evals use demo services
- **B3** (`write_report`, evidence paths) · no `v0.1.0-mvp` tag yet

---

## Step 4.1 — Bring in the real flow

1. Write `environments/staging.yaml` (or local) for the real system. Use only secret references.
2. Write a **service map** by hand for the services in this one flow (Phase 6 automates this later).
3. Write 5–10 scenarios: happy path, invalid input, sold out, duplicate submit, and payment failure.
4. If possible, add `traceparent` propagation to the services in this flow (OpenTelemetry auto-instrumentation
   for HTTP + the Kafka client). This is the single biggest quality boost for analysis.

## Step 4.2 — Evidence bundles

`src/qa_mcp/analysis/evidence.py`. For each failed step, build and store `reports/<run_id>/evidence/<step_result_id>.json`:

```python
class Evidence(BaseModel):
    scenario: str; step: str; trace_id: str
    request: dict                    # redacted
    response: dict                   # status, headers subset, body excerpt (≤ 4 KB)
    failures: list[Failure]
    expectations: list[ExpectationResult]   # met / unmet + near misses
    logs: dict[str, list[str]]       # container -> lines in the step window (≤ 50 per container, ERROR/WARN first)
    infra: dict[str, dict]           # container -> health + cpu/mem at failure time
    trace: dict | None               # spans from Jaeger, summarized: service, op, duration, error
    related_flow: list[str]          # flow lines from the service map that include this step's service
```

Jaeger fetch: `GET http://jaeger:16686/api/traces/{trace_id}` → reduce to
`[{service, operation, duration_ms, error, parent}]`.

## Step 4.3 — Failure grouping

`src/qa_mcp/analysis/grouping.py`

A signature is a hash of: `step name + failure kind + entity + normalized message`.

Normalization removes noise so the same problem groups together:

```python
NORMALIZERS = [
    (r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>"),
    (r"\b[0-9a-f]{16,}\b", "<hex>"),
    (r"\d{4}-\d{2}-\d{2}[T ][\d:.]+Z?", "<ts>"),
    (r"\b\d+\b", "<n>"),
]
```

Each group: `{group_id, signature, title, count, scenarios[], first_seen_step, example_evidence_ids[:3]}`.
Title example: `"kafka: order.created not consumed by payment-svc (47 occurrences)"`.

## Step 4.4 — Analysis tools (all output is bounded)

| Tool | Returns | Limit |
|---|---|---|
| `get_run_summary(run_id)` | totals, duration, pass rate, top 10 groups, slowest steps | ~2 KB |
| `get_failure_groups(run_id)` | all groups (title, count, scenarios sample) | 50 groups |
| `get_failure_evidence(group_id, n=1)` | evidence for n examples | n ≤ 3, ~8 KB each |
| `get_service_map(service?)` | map entries + flows | one service or a summary |

Every truncated field includes `"truncated": true, "full": "reports/<run_id>/..."`.

## Step 4.5 — MCP prompts

```python
@mcp.prompt()
def analyze_run(run_id: str) -> str:
    return f"""You are a QA analyst. For run {run_id}:
1. Call get_run_summary. 2. For each failure group (largest first, up to 5) call get_failure_evidence.
3. Use get_service_map to trace the flow across services.
4. For each group report: symptom, failing service, evidence (quote log lines / unmet expectations),
   likely root cause, confidence (high/med/low), suggested fix or next check.
5. Separate likely-flaky or environment issues from real defects.
Do not invent evidence; say 'unknown' when evidence is insufficient."""
```

Also `triage_failure_group(group_id)` for working through a single group.

## Step 4.6 — Report output

`write_report(run_id, markdown)` saves the AI's analysis to `reports/<run_id>/analysis.md`, links it
from `report.html`, and makes it available as a resource. The AI writes the content, and the MCP
stores it.

---

## Testing

**Unit**
- normalization: two messages that differ only in IDs/timestamps → the same signature
- grouping: 47 identical failures + 3 different ones → 2 groups with the right counts
- evidence size limits are enforced (feed in 10 MB of logs → capped, with `truncated: true`)

**Integration**
- demo with `BUG_PAYMENT_NO_CONSUME=1`: 50 scenarios → 1 group, and its evidence shows the unmet kafka
  expectation + near misses + payment-svc logs

**AI evaluation (by hand, repeat after any analysis tool change)**

| Injected bug | Claude must identify |
|---|---|
| payment consumer down | payment-svc not consuming `order.created` |
| missing Redis decrement | order-svc skips the cache update |
| wrong response schema | order-svc contract break (field name) |
| error log storm | order-svc errors, with a quoted log line |

Keep the results in `docs/evals/phase-4.md` (bug, what Claude said, correct yes/no).

## Confirm (checklist)

- [ ] The real flow's scenarios pass on a healthy environment
- [ ] No tool output goes over its limit (test enforced)
- [ ] All 4 eval bugs are identified correctly, with quoted evidence
- [ ] The report is saved and linked from the HTML report
- [ ] **MVP demo:** "run the purchase suite on staging and analyze it" → run → report, with no manual steps
- [ ] Commit + tag: `v0.1.0-mvp`
