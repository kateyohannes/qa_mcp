"""Load environment and scenario YAML from a name or an allowed path."""

import os
from pathlib import Path

import yaml

from qa_mcp.config.models import Environment, Scenario
from qa_mcp.ids import SERVICE
from qa_mcp.paths import config_roots, project_root, sandbox_roots


def load_environment(name: str) -> Environment:
    """Load environments/<name>.yaml. A path is accepted only inside a test sandbox."""
    if SERVICE.fullmatch(name) and "/" not in name and "\\" not in name:
        directories = [project_root() / "environments"]
        if os.environ.get("QA_MCP_ALLOW_EXAMPLES", "1") == "1":
            directories.append(project_root() / "examples" / "environments")
        directories.extend(base / "environments" for base in config_roots())
        for directory in directories:
            path = (directory / f"{name}.yaml").resolve()
            if path.is_file() and path.is_relative_to(directory.resolve()):
                loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
                return Environment.model_validate(loaded)
        raise FileNotFoundError(name)
    candidate = Path(name)
    if candidate.is_absolute():
        resolved = candidate.resolve()
        for root in sandbox_roots():
            if resolved.is_file() and resolved.is_relative_to(root):
                loaded = yaml.safe_load(resolved.read_text(encoding="utf-8"))
                return Environment.model_validate(loaded)
    raise ValueError("environment name is not allowed")


def load_scenario(name: str) -> Scenario:
    from qa_mcp.paths import resolve_allowed

    path = resolve_allowed(name, "scenarios/{name}.yaml", "examples/scenarios/{name}.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Scenario.model_validate(loaded)
