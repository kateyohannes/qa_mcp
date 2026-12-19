"""Load environment and scenario YAML from a name or an allowed path."""

import os
from pathlib import Path

import yaml

from qa_mcp.config.models import Environment, Scenario, ServiceMap
from qa_mcp.ids import SERVICE
from qa_mcp.paths import config_roots, project_root, sandbox_roots


def load_environment(name: str) -> Environment:
    """Load environments/<name>.yaml. A path is accepted only inside a test sandbox."""
    if SERVICE.fullmatch(name) and "/" not in name and "\\" not in name:
        directories = [base / "environments" for base in config_roots()]
        directories.append(project_root() / "environments")
        if os.environ.get("QA_MCP_ALLOW_EXAMPLES", "1") == "1":
            directories.append(project_root() / "examples" / "environments")
        for directory in directories:
            path = (directory / f"{name}.yaml").resolve()
            if path.is_file() and path.is_relative_to(directory.resolve()):
                loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
                environment = Environment.model_validate(loaded)
                environment.project = environment.project or str(path.parent.parent)
                return environment
        raise FileNotFoundError(name)
    candidate = Path(name)
    if candidate.is_absolute():
        resolved = candidate.resolve()
        for root in sandbox_roots():
            if resolved.is_file() and resolved.is_relative_to(root):
                loaded = yaml.safe_load(resolved.read_text(encoding="utf-8"))
                environment = Environment.model_validate(loaded)
                environment.project = environment.project or str(resolved.parent)
                return environment
    raise ValueError("environment name is not allowed")


def load_scenario(name: str) -> Scenario:
    from qa_mcp.paths import resolve_allowed

    path = resolve_allowed(name, "scenarios/{name}.yaml", "examples/scenarios/{name}.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return Scenario.model_validate(loaded)


# The bundled demo map: used only when no config root has a map and none is named.
EXAMPLE_MAP = "examples/service-map.yaml"


def service_map_path(name: str | None = None) -> Path:
    """Where the service map is: the named map (a name or an allowed path); else
    service-map.yaml (or maps/service-map.yaml) in the first config root that has one; else the
    bundled example map. Every tool resolves the map here, so they all see the same one."""
    from qa_mcp.paths import resolve_allowed

    if not name:
        for base in [*config_roots(), project_root()]:
            for candidate in (base / "service-map.yaml", base / "maps" / "service-map.yaml"):
                if candidate.is_file() and candidate.resolve().is_relative_to(base.resolve()):
                    return candidate.resolve()
    return resolve_allowed(
        name or EXAMPLE_MAP,
        "examples/{name}.yaml",
        "maps/{name}.yaml",
        "service-maps/{name}.yaml",
    )


def load_service_map(name: str | None = None) -> ServiceMap:
    path = service_map_path(name)
    return ServiceMap.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


def environment_map(env: str | None) -> str | None:
    """The `service_map` an environment names, or None (also when it can't be loaded)."""
    if not env:
        return None
    try:
        return load_environment(env).service_map
    except Exception:
        return None


def repo_path(local_path: str, map_path: Path) -> Path:
    """A service map `repos.*.local_path`; a relative one is relative to the map file."""
    local = Path(local_path).expanduser()
    return local if local.is_absolute() else (map_path.parent / local).resolve()
