# Phase 1 — Spec loader, secrets, step runner (weeks 2–3)

**Goal:** run a chained API scenario (`login → create order → get order`) with response
schema validation, and no secret value ever reaching a tool output.

**Done when:** the scenario passes against the demo, `BUG_WRONG_SCHEMA=1` is detected, and
the redaction test passes.

```bash
uv add httpx hvac python-dotenv jinja2 jsonpath-ng prance openapi-spec-validator fastjsonschema jsonschema
uv add --dev respx
```


## Implementation status (code check at `17a2600`, 2026-12-17)

**Status: ✅ done, with open blockers.** Code: `secrets/` (`resolver.py`, `redact.py`, `guard.py`), `spec/openapi.py`, `runner/step.py`, `runner/scenario.py`.

Where the code differs: every tool is wrapped by `secrets/guard.py::guarded` (scrubs outputs and errors, plus an audit log). OAS 3.0 → fastjsonschema, OAS 3.1 → jsonschema 2020-12.

Open (see [fix prompt](../prompts/fix-code-audit-blockers.md)):
- **B2**: `run_step` / `run_scenario` have no production check
- **B4**: `load_environment` / `load_scenario` accept any file path, and `load_openapi(source)` accepts any URL or file

---

## Step 1.1 — Secrets resolver (build this first)

`src/qa_mcp/secrets/resolver.py`

Supported references:

| Ref | Meaning |
|---|---|
| `env:NAME` | process environment variable |
| `file:.env#NAME` | a key in a dotenv file |
| `vault:secret/shop/postgres#password` | Vault KV v2 path + key |

```python
class SecretResolver:
    def __init__(self, vault_client: hvac.Client | None, redactor: "Redactor"): ...
    def resolve(self, ref: str) -> str:
        scheme, _, rest = ref.partition(":")
        value = {"env": self._env, "file": self._file, "vault": self._vault}[scheme](rest)
        self.redactor.register(value)        # every resolved value is registered
        return value
```

- Vault ref format: `vault:<mount>/<path>#<key>`. The first segment is the KV v2 mount, so
  `vault:secret/shop/postgres#password` → `client.secrets.kv.v2.read_secret_version(mount_point="secret", path="shop/postgres")["data"]["data"]["password"]`.
- Vault auth: token from `VAULT_TOKEN` or AppRole (`VAULT_ROLE_ID`/`VAULT_SECRET_ID`).
- Cache values per run (not across runs), so rotation still works.
- **There is no tool that returns a secret value.** The only tool here is
  `check_secrets(env)`, which returns `{alias: "resolved" | "missing" | "error: <reason>"}`.

## Step 1.2 — Redaction layer

`src/qa_mcp/secrets/redact.py`

```python
class Redactor:
    MASK = "***"
    def __init__(self): self._values: set[str] = set()
    def register(self, v: str) -> None:
        if v and len(v) >= 8: self._values.add(v)   # shorter values would mask normal text; test secrets must be ≥ 8 chars
    def scrub(self, obj):                     # recursively scrub str / dict / list
        ...
```

Wire it in three places:
1. a **structlog processor** that scrubs every log event
2. a **tool output wrapper**: a decorator on every `@mcp.tool()` that scrubs the return value
3. **exception messages** before they're returned (connection errors often include URLs with passwords)

Also scrub known-sensitive headers (`Authorization`, `Cookie`, `X-Api-Key`) whatever their value.

## Step 1.3 — OpenAPI loader

`src/qa_mcp/spec/openapi.py`

1. Load from a URL or file (`prance.ResolvingParser` resolves `$ref`s).
2. Validate with `openapi-spec-validator`. Report errors but continue if they aren't fatal.
3. Build the **endpoint index**:
   ```python
   class Endpoint(BaseModel):
       method: str; path: str; operation_id: str | None
       params: list[Param]; request_schema: dict | None
       responses: dict[str, dict]        # status -> schema
       security: list[str]
   ```
4. **Precompile** each response schema, cached by `(spec_id, method, path, status)`:
   - **OpenAPI 3.0** → `fastjsonschema.compile` (fast, draft-04/07)
   - **OpenAPI 3.1** (FastAPI produces 3.1) uses JSON Schema 2020-12, which fastjsonschema doesn't fully support →
     `jsonschema.Draft202012Validator` (slower but correct). Pick by the spec's `openapi` version.
   - If `prance` has trouble resolving a 3.1 spec, fall back to `jsonref` for `$ref` resolution.
5. Path matching: compile `/orders/{id}` → regex `^/orders/(?P<id>[^/]+)$`, so the runner can find
   the endpoint for `GET /orders/123`.

Tools:
- `load_openapi(service, source)` → `{endpoints: N, warnings: [...]}`
- `list_endpoints(service, filter?)` → compact list `METHOD path — summary` (capped at 200)
- `describe_endpoint(service, method, path)` → params, request schema, response codes (truncated)

## Step 1.4 — Step runner

`src/qa_mcp/runner/step.py`

Steps to run one step:
1. **Render** `headers`, `body` and the `call` path with the sandboxed Jinja environment
   (`jinja2.sandbox.SandboxedEnvironment`, `StrictUndefined` so an undefined variable is an error).
   Context = scenario vars + extracted vars + `secret(alias)` function.
2. **Trace:** generate a W3C `traceparent` (`00-<32hex trace_id>-<16hex span_id>-01`) and add
   the header. Store `trace_id` on the step result.
3. **Send** with a shared `httpx.AsyncClient` per environment (timeouts: connect 5s, read 30s).
4. **Assert:**
   - `status`: equals or is in a list
   - `schema: true`: find the endpoint + status in the index → run the compiled validator → collect errors
   - `json`: `{"$.status": "PENDING"}` checks with jsonpath-ng
   - `max_ms`: elapsed time
5. **Extract:** `{"order_id": "$.id"}` → into the context. An extraction that matches nothing is a failure.
6. **Result:**
   ```python
   class StepResult(BaseModel):
       name: str; ok: bool; status: int | None; elapsed_ms: float; trace_id: str
       failures: list[Failure]       # {kind: status|schema|json|latency|extract|error, detail}
       request: RedactedRequest; response_excerpt: str   # body truncated to 2 KB
   ```

## Step 1.5 — Scenario executor

`src/qa_mcp/runner/scenario.py`

- Run the steps in order. Stop at the first failure (default) or continue if `continue_on_failure: true`.
- **Always run `teardown`**, even after a failure (try/finally).
- Return `ScenarioResult {scenario, ok, steps[], duration_ms}`.

## Step 1.6 — Tools

```python
@mcp.tool()
async def run_step(env: str, step_yaml: str, vars: dict | None = None) -> dict: ...

@mcp.tool()
async def run_scenario(env: str, scenario_path: str) -> dict:
    """Run ONE scenario synchronously (for authoring/debugging). Use start_run for suites."""
```

Example `examples/environments/local.yaml`:

```yaml
name: local
base_urls: { order-svc: http://localhost:8001, payment-svc: http://localhost:8002 }
secrets:
  api_user: env:QA_USER
  api_pass: vault:secret/shop/api#password
connections: {}
```

---

## Testing

**Unit**
- `test_redact.py`: register a value → scrubbed in nested dicts, lists, exception text and URLs
- `test_resolver.py`: env / file / vault (mock `hvac`) and unknown scheme → error
- `test_openapi.py`: fixture spec with `$ref`s → index count, path regex matching, compiled validators
- `test_step.py` (with `respx` to mock HTTP):
  - status mismatch → `Failure(kind="status")`
  - response missing a required field → `Failure(kind="schema")` with the JSON path
  - extraction feeds the next step's header
  - an undefined template variable → a clear error naming the variable
  - `traceparent` header present and well-formed
- `test_scenario.py`: teardown runs after a failing step

**The redaction leak test (required)**
`tests/unit/test_no_secret_leak.py`: set `env:QA_SECRET=S3cr3t-Leak-Probe`, use it in headers, the
body and a URL, force errors (bad host, 500 response), call **every registered tool**, and
assert that `S3cr3t-Leak-Probe` doesn't appear in any output or captured log. Add each new
tool to this test in every later phase.

**Integration** (test bed running)
- `run_scenario(local, ticket_purchase.yaml)` → ok
- `BUG_WRONG_SCHEMA=1` → step `buy` fails with `kind=schema`, and the detail mentions `id`

```bash
uv run pytest tests/unit
uv run pytest -m integration -k phase1
```

## Confirm (checklist)

- [ ] All unit tests are green, including the leak test
- [ ] `load_openapi(order-svc, http://localhost:8001/openapi.json)` → endpoint count matches
- [ ] In Claude: "list the order-svc endpoints" → a compact list
- [ ] In Claude: "run the ticket_purchase scenario on local" → passes, with a trace ID per step
- [ ] Turn on `BUG_WRONG_SCHEMA` → Claude reports the schema failure with the field name
- [ ] Grep the logs for the Vault test password → nothing found
- [ ] Commit: `phase-1: spec, secrets, runner`
