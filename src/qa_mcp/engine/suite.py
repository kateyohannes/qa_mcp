"""Expand a suite file into validated scenario paths."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field

from qa_mcp.config.load import load_scenario
from qa_mcp.paths import project_root, resolve_allowed


class Selector(BaseModel):
    model_config = ConfigDict(extra="forbid")

    paths: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)


class SuiteSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    suite: str
    include: Selector
    exclude: Selector = Field(default_factory=Selector)
    concurrency: int = 20
    timeout_per_scenario: str = "120s"
    allow_production: bool = False
    read_only: bool = False
    data_strategy: Literal["none", "namespaced", "pooled", "ephemeral"] = "none"
    retry_flaky: int = 0


def parse_duration(text: str) -> float:
    raw = text.strip()
    if raw.endswith("ms"):
        return float(raw[:-2]) / 1000
    if raw.endswith("s"):
        return float(raw[:-1])
    if raw.endswith("m"):
        return float(raw[:-1]) * 60
    return float(raw)


def load_suite(name: str) -> tuple[SuiteSpec, Path]:
    path = resolve_allowed(name, "suites/{name}.yaml", "examples/suites/{name}.yaml")
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    return SuiteSpec.model_validate(loaded), path


def expand_suite(spec: SuiteSpec, suite_path: Path) -> list[Path]:
    """Return scenario files. Invalid scenarios raise before any run starts."""
    from qa_mcp.paths import config_roots

    roots = [suite_path.parent, project_root(), *config_roots()]
    found: dict[Path, Path] = {}
    for pattern in spec.include.paths:
        for root in roots:
            for path in sorted(root.glob(pattern)):
                if path.is_file():
                    found[path.resolve()] = path.resolve()
    if not found:
        raise FileNotFoundError(f"suite {spec.suite!r} matched no scenarios")
    selected: list[Path] = []
    errors: list[str] = []
    for path in sorted(found):
        try:
            scenario = load_scenario(str(path))
        except Exception as exc:
            errors.append(f"{path}: {exc}")
            continue
        if spec.read_only:
            for step in [*scenario.steps, *scenario.teardown]:
                method = step.call.split(" ", 1)[0].upper()
                if method != "GET":
                    errors.append(
                        f"{path}: {step.name} is {method}; a read-only suite allows GET only"
                    )
        if spec.data_strategy in {"namespaced", "pooled"} and not scenario.teardown:
            errors.append(f"{path}: {spec.data_strategy} suites require a teardown")
        tags = set(scenario.tags)
        if spec.include.tags and tags.isdisjoint(spec.include.tags):
            continue
        if spec.exclude.tags and not tags.isdisjoint(spec.exclude.tags):
            continue
        selected.append(path)
    if errors:
        raise ValueError("invalid scenarios:\n" + "\n".join(errors))
    if not selected:
        raise FileNotFoundError(f"suite {spec.suite!r} matched no scenarios after tag filters")
    return selected
