# Phase 5 — Load and performance (weeks 9–10)

**Goal:** load and performance tests generated from the same scenarios. k6 produces the load,
Docker stats show where the bottleneck is, and baselines catch regressions.

**Done when:** a load test reports latency percentiles + the bottleneck container, and
`BUG_SLOW_MS=500` is flagged as a regression against the baseline.

Install k6 on the host and in the CI image (`brew install k6` / the official Docker image `grafana/k6`).


## Implementation status (revalidated at `070185d`, 2026-12-17)

**Status: ✅ done (ramp profile only inspected).** Code: `perf/k6gen.py`, `perf/runner.py`, `perf/stats.py`, `perf/summary.py`, `load/`.

Where the code differs (k6 **2.2.0**): `--summary-export` stats are flat (`med`, `p(95)`), not under `values`. Tagged series appear only when a threshold names the tag. `p(95)` needs `K6_SUMMARY_TREND_STATS`. `--out json=` writes plain JSON, which the runner gzips. A p95 rise under 10ms is ignored as noise. Saturation = cores used ÷ `NanoCpus` quota.

- ✅ The load policy now comes from `policy.require` (B2), and the k6 unit test skips when k6 isn't installed (H1).
- ⬜ `load/purchase_ramp.yaml` has not been executed.

---

## Step 5.1 — Load profile model

```yaml
# load/purchase_ramp.yaml
load_test: purchase_ramp
scenario: scenarios/ticket_purchase.yaml
env: perf
profile:
  executor: ramping-vus          # or constant-arrival-rate for RPS targets
  stages: [{duration: 1m, target: 20}, {duration: 3m, target: 100}, {duration: 1m, target: 0}]
thresholds:
  http_req_failed: ["rate<0.01"]
  "http_req_duration{step:buy}": ["p(95)<400"]
data:
  event_ids: { range: [1000, 1999] }    # each VU uses its own data (no seat collisions)
```

## Step 5.2 — k6 script generator

`src/qa_mcp/perf/k6gen.py` renders a JS template from the scenario:

```javascript
import http from 'k6/http';
import { check } from 'k6';
export const options = {{ options_json }};
export default function () {
  const ctx = { event_id: {{ data_expr }} };
  {% for s in steps %}
  {
    const res = http.{{ s.method }}(`${__ENV.BASE_{{ s.service_env }}}{{ s.path_js }}`,
      {{ s.body_js }}, { headers: {{ s.headers_js }}, tags: { step: '{{ s.name }}' } });
    check(res, { '{{ s.name }} status': (r) => {{ s.status_check_js }} });
    {% for var, path in s.extract.items() %}ctx['{{ var }}'] = res.json('{{ path | k6path }}');{% endfor %}
  }
  {% endfor %}
}
```

Rules:
- **Secrets** go in through `__ENV` variables set when the k6 process starts. They're never written into the script file.
- Side-effect watchers are **off** during load (too much volume). Run a sample of functional checks afterwards instead (Step 5.6).
- Tag every request with `step` so k6 reports per-step metrics.

## Step 5.3 — Run k6

```bash
k6 run --summary-export reports/<run_id>/k6-summary.json \
       --out json=reports/<run_id>/k6-points.json.gz \
       script.js
```

Start it as an asyncio subprocess, stream stdout progress into `run_status`, and enforce the max
duration. Parse the summary → per step p50/p90/p95/p99, RPS, error rate, and the threshold results.

## Step 5.4 — Docker stats sampler

While k6 runs, sample `container.stats(stream=False)` every 2s for the containers in the flow:
CPU % (from cpu_delta / system_delta × online CPUs), memory used/limit, network rx/tx.
Save a time series to `reports/<run_id>/stats.json`.

**Bottleneck heuristic:** the container with the highest CPU or memory saturation (> 85%) during the
window where p95 got worse. Also note any container that restarted or went unhealthy.

## Step 5.5 — Baselines and regressions

```sql
perf_baselines(env TEXT, load_test TEXT, step TEXT, p95_ms REAL, rps REAL, error_rate REAL,
               run_id TEXT, created_at, PRIMARY KEY(env, load_test, step))
```

- `set_baseline(run_id)` (explicit, human-approved) stores the run's per-step numbers
- regression = `p95 > baseline × (1 + tolerance)` (default 15%) or `error_rate > baseline + 0.5pp`
- `compare_runs(run_a, run_b)` works for both functional runs (new failures, fixed, still failing)
  and perf runs (per-step deltas)

## Step 5.6 — Post-load sanity

After the load finishes, run a small functional sample (e.g. 10 purchase scenarios with watchers on).
Load often breaks things that only show up afterwards (consumer lag, DLQ, stuck locks).
Also check Kafka consumer lag for the flow's consumer groups. It should return to ~0 within N seconds.

## Step 5.7 — Tools and guards

- `run_load_test(load_test, env)` → run_id (async, same engine and status as functional runs)
- `get_perf_summary(run_id)` → per-step table, threshold results, bottleneck, regressions, consumer lag
- `set_baseline(run_id)`, `compare_runs(a, b)`
- **Guard:** refuse if `env.allow_load` is false or `env.is_production` is true. No exceptions.

---

## Testing

**Unit**
- generator: the generated script passes `k6 inspect script.js`. Extraction + templating translate correctly.
- summary parser using a fixture k6 summary
- CPU % calculation using fixture stats payloads
- regression math: 10%, 15%, 16% over baseline at a 15% tolerance → pass, pass, fail

**Integration (test bed)**
1. healthy run → `set_baseline`
2. `BUG_SLOW_MS=500` → run again → `buy` flagged as a regression, other steps not flagged
3. constrain `payment-svc` (`cpus: 0.2` in compose) → it shows up as the bottleneck
4. guard: `run_load_test` on an env with `allow_load: false` → refused

## Confirm (checklist)

- [ ] k6 script generated from `ticket_purchase` runs without hand edits
- [ ] The perf summary shows per-step percentiles + bottleneck + consumer lag
- [ ] The slow-endpoint bug is detected as a regression, and only that step is flagged
- [ ] The production/allow_load guard can't be bypassed through any tool
- [ ] In Claude: "load test purchase on perf and compare with the baseline" → a correct analysis
- [ ] Commit: `phase-5: load and performance`
