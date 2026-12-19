"""Exercise all services on a private, explicitly selected Compose project."""

import os
import subprocess
from pathlib import Path

import pytest
import yaml

from qa_mcp.config.load import load_environment
from qa_mcp.server import run_scenario
from qa_mcp.watchers.hub import close_hub


@pytest.mark.skipif(not os.getenv("QA_TEST_COMPOSE"), reason="requires disposable platform")
async def test_platform_evidence(tmp_path: Path) -> None:
    project = os.environ["QA_TEST_COMPOSE"]
    assert project.startswith("qaevidence-")

    def port(service: str, internal: str) -> str:
        address = subprocess.check_output(
            [
                "docker",
                "compose",
                "-p",
                project,
                "-f",
                "platform/docker-compose.yml",
                "port",
                service,
                internal,
            ],
            text=True,
        ).strip()
        assert address.startswith("127.0.0.1:")
        return address.split(":")[-1]

    env = load_environment("platform")
    env.base_urls["edunex"] = "http://127.0.0.1:" + port("gateway", "8000")
    pg = env.connections["pg_platform"]
    pg.url = pg.url.replace(":54321/", ":" + port("postgres", "5432") + "/")
    assert pg.url.split("@")[-1].startswith("127.0.0.1:")
    file = tmp_path / "env.yaml"
    file.write_text(yaml.safe_dump(env.model_dump(mode="json", by_alias=True)))
    try:
        result = await run_scenario(str(file), "platform_e2e")
        steps = result.get("steps", [])
        effects = [e for s in steps for e in s["effects"]]
        assert len(steps) == 29, result.get("error")
        assert result["ok"], [(s["name"], s["failures"]) for s in steps if not s["ok"]]
        assert all(e["met"] for e in effects)
        assert sum(e["expectation"].startswith("probe ") for e in effects) >= 18
        assert all(s["verdict"] == "PASS" for s in steps)
    finally:
        await close_hub()
