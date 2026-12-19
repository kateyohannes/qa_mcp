from pathlib import Path

import yaml

from qa_mcp.config.models import Environment, Scenario
from qa_mcp.config.validate import validate_scenario_text, validate_service_map_text

ROOT = Path(__file__).resolve().parents[2]


def test_ticket_purchase_parses() -> None:
    text = (ROOT / "examples/scenarios/ticket_purchase.yaml").read_text(encoding="utf-8")
    result = validate_scenario_text(text)
    assert result == {"ok": True}
    scenario = Scenario.model_validate(yaml.safe_load(text))
    assert scenario.scenario == "ticket_purchase"
    assert scenario.steps[1].expect.schema_ is True
    assert scenario.steps[1].expect.status == 201


def test_staging_environment_parses() -> None:
    text = (ROOT / "examples/environments/staging.yaml").read_text(encoding="utf-8")
    env = Environment.model_validate(yaml.safe_load(text))
    assert env.name == "staging"
    assert env.allow_load is False
    assert env.connections["pg_main"].read_only is True


def test_unknown_field_reports_path() -> None:
    text = """
scenario: bad
steps:
  - name: buy
    call: POST /orders
    expect:
      stauts: 201
"""
    result = validate_scenario_text(text)
    assert result["ok"] is False
    paths = [err["path"] for err in result["errors"]]
    assert any("stauts" in path for path in paths)


def test_wrong_op_is_rejected() -> None:
    text = """
scenario: bad
steps:
  - name: buy
    call: POST /orders
    expect:
      db:
        - { source: pg_main, table: orders, op: INSERTED }
"""
    result = validate_scenario_text(text)
    assert result["ok"] is False
    assert any("op" in err["path"] for err in result["errors"])


def test_service_map_example_is_valid() -> None:
    text = (ROOT / "examples/service-map.yaml").read_text(encoding="utf-8")
    assert validate_service_map_text(text) == {"ok": True}


def test_missing_dependency_is_rejected() -> None:
    text = """
services:
  order-svc:
    depends_on: [missing]
flows: []
"""
    result = validate_service_map_text(text)
    assert result["ok"] is False
    assert any("missing" in err["msg"] for err in result["errors"])
    assert any("depends_on" in err["path"] for err in result["errors"])


def test_unknown_flow_service_is_rejected() -> None:
    text = """
services:
  order-svc: {}
flows:
  - "order.created → ghost-svc"
"""
    result = validate_service_map_text(text)
    assert result["ok"] is False
    assert any("ghost-svc" in err["msg"] for err in result["errors"])
