"""Write JSON Schemas for the Phase 0 config models."""

import json
from pathlib import Path

from pydantic import BaseModel

from qa_mcp.config.models import Environment, Scenario, ServiceMap

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "schemas"


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    models: dict[str, type[BaseModel]] = {
        "scenario.json": Scenario,
        "service-map.json": ServiceMap,
        "environment.json": Environment,
    }
    for name, model in models.items():
        path = OUT / name
        path.write_text(json.dumps(model.model_json_schema(), indent=2) + "\n", encoding="utf-8")
        print(path.relative_to(ROOT))


if __name__ == "__main__":
    main()
