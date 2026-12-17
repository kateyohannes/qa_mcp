import json
from io import StringIO
from pathlib import Path

import httpx
import pytest
import respx

from qa_mcp.secrets.logging import configure_logging
from qa_mcp.server import (
    arm_watchers,
    cancel_run,
    check_contracts,
    check_secrets,
    collect_changes,
    describe_endpoint,
    docker_health,
    docker_logs,
    docker_stats,
    health,
    inject_failure,
    list_endpoints,
    load_openapi,
    run_scenario,
    run_schemathesis,
    run_security_checks,
    run_status,
    run_step,
    start_run,
    validate_scenario,
    validate_service_map,
)

SECRET = "S3cr3t-Leak-Probe"


async def test_no_secret_in_tool_output_or_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("QA_SECRET", SECRET)
    env_path = tmp_path / "leak.yaml"
    env_path.write_text(
        "name: leak\nbase_urls: {order-svc: http://order.test}\n"
        "connections:\n  pg_main:\n    kind: postgres\n"
        f"    url: postgresql://qa:{SECRET}@127.0.0.1:1/shop\n    read_only: true\n"
        "secrets: {qa: env:QA_SECRET}\n",
        encoding="utf-8",
    )
    scenario_path = tmp_path / "leak-scenario.yaml"
    scenario_path.write_text(
        """
scenario: leak
steps:
  - name: boom
    call: POST /{{ secret('qa') }}
    service: order-svc
    headers:
      Authorization: "Bearer {{ secret('qa') }}"
      X-Api-Key: "{{ secret('qa') }}"
    body:
      note: "{{ secret('qa') }}"
""",
        encoding="utf-8",
    )
    logs = StringIO()
    configure_logging(logs)
    outputs: list[object] = []

    outputs.append(check_secrets(str(env_path)))
    outputs.append(health())
    outputs.append(validate_scenario(f"scenario: x\nsteps:\n  - name: {SECRET}\n  call: 1\n"))
    outputs.append(validate_service_map(f"services:\n  {SECRET}:\n    depends_on: [missing]\n"))
    outputs.append(load_openapi("shop", str(Path("tests/fixtures/shop-openapi.yaml"))))
    outputs.append(list_endpoints("shop", SECRET))
    outputs.append(describe_endpoint("shop", "GET", "/orders/{id}"))

    with respx.mock:
        respx.get("http://order.test/openapi.json").mock(
            return_value=httpx.Response(
                200,
                json={"openapi": "3.0.3", "info": {"title": "t", "version": "1"}, "paths": {}},
            )
        )
        respx.post(url__regex=r"http://order\.test/.*").mock(
            return_value=httpx.Response(500, text=SECRET)
        )
        outputs.append(
            await run_step(
                str(env_path),
                """
name: probe
call: POST /{{ secret('qa') }}
service: order-svc
headers:
  Authorization: "Bearer {{ secret('qa') }}"
body:
  note: "{{ secret('qa') }}"
""",
            )
        )
        outputs.append(await run_scenario(str(env_path), str(scenario_path)))

    outputs.append(await start_run(str(tmp_path / "missing-suite.yaml"), str(env_path)))
    outputs.append(await run_status("missing"))
    outputs.append(await cancel_run("missing"))
    outputs.append(await arm_watchers(str(env_path), "pg_main: [orders]\n"))
    outputs.append(await collect_changes("missing"))
    outputs.append(await docker_logs("no-such-container", "0"))
    outputs.append(await docker_health("no-such-container"))
    outputs.append(await docker_stats("no-such-container"))
    outputs.append(
        check_contracts(
            "asyncapi: '2.6.0'\nchannels: {}\n",
            "asyncapi: '2.6.0'\nchannels: {}\n",
            "asyncapi",
            "payment-svc",
        )
    )
    outputs.append(await run_security_checks("order-svc", str(env_path)))
    outputs.append(await run_schemathesis("order-svc", str(env_path), 1, "all", "/orders"))
    prod = tmp_path / "prod.yaml"
    prod.write_text(
        env_path.read_text(encoding="utf-8") + "is_production: true\n",
        encoding="utf-8",
    )
    outputs.append(
        await inject_failure(str(prod), "testbed-payment-svc-1", "stop", "1s", approved_by=SECRET)
    )

    blob = json.dumps(outputs) + logs.getvalue()
    assert SECRET not in blob
    assert "***" in json.dumps(outputs)
