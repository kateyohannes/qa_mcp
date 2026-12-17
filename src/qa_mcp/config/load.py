"""Load environment and scenario YAML from a name or a path."""

import yaml

from qa_mcp.config.models import Environment, Scenario
from qa_mcp.paths import resolve_named_file


def load_environment(name: str) -> Environment:
    if "://" in name:
        raise ValueError("environments are loaded from environments/, not from a URL")
    path = resolve_named_file(
        name,
        "examples/environments/{name}.yaml",
        "environments/{name}.yaml",
    )
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Environment.model_validate(loaded)


def load_scenario(name: str) -> Scenario:
    path = resolve_named_file(
        name,
        "examples/scenarios/{name}.yaml",
        "scenarios/{name}.yaml",
    )
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Scenario.model_validate(loaded)
