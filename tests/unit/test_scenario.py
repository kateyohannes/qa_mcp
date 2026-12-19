import httpx
import respx

from qa_mcp.config.models import Environment, Scenario
from qa_mcp.runner.scenario import execute_scenario
from qa_mcp.secrets.resolver import SecretResolver


async def test_teardown_runs_after_a_failing_step() -> None:
    scenario = Scenario.model_validate(
        {
            "scenario": "cleanup",
            "steps": [
                {
                    "name": "buy",
                    "call": "POST /orders",
                    "service": "order",
                    "expect": {"status": 201},
                }
            ],
            "teardown": [{"name": "cleanup", "call": "DELETE /orders/1", "service": "order"}],
        }
    )
    environment = Environment.model_validate(
        {"name": "t", "base_urls": {"order": "http://order.test"}, "connections": {}}
    )
    with respx.mock:
        respx.post("http://order.test/orders").mock(return_value=httpx.Response(500, json={}))
        cleanup = respx.delete("http://order.test/orders/1").mock(return_value=httpx.Response(204))
        result = await execute_scenario(scenario, environment, SecretResolver())
    assert result.ok is False
    assert cleanup.called
    assert [step.name for step in result.steps] == ["buy", "cleanup"]
