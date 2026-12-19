"""Launch a private Compose project and a fresh QA-MCP stdio session."""

import asyncio
import json
import os
import secrets
import subprocess
import sys
import tempfile
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import yaml
from domain import ROUTES
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

HERE = Path(__file__).resolve().parent


class Lab:
    def __init__(self, root):
        self.root = root
        self.project = "commerce-" + secrets.token_hex(5)
        self.env = {
            **os.environ,
            **{
                key: secrets.token_hex(24)
                for key in ("DB_ADMIN", "OBSERVER", "CUSTOMER_KEY", *(f"PW_{r}" for r in ROUTES))
            },
        }
        self.report = {
            "project": self.project,
            "started": datetime.now(UTC).isoformat(),
            "cases": [],
        }

    def compose(self, *args):
        return subprocess.check_output(
            ["docker", "compose", "-p", self.project, "-f", str(HERE / "compose.yaml"), *args],
            env=self.env,
            text=True,
            timeout=240,
        ).strip()

    def endpoint(self, role, port):
        value = self.compose("port", role, str(port))
        assert value.startswith("127.0.0.1:")
        return value

    def configure(self):
        for folder in ("environments", "scenarios"):
            (self.root / folder).mkdir()
        pg = self.endpoint("postgres", 5432)
        self.bus = "nats://" + self.endpoint("bus", 4222)
        self.dbs = {
            role: f"postgresql://observer:{self.env['OBSERVER']}@{pg}/{role}" for role in ROUTES
        }
        config = {
            "name": self.project,
            "base_urls": {
                role: "http://" + self.endpoint(role, 8000) for role in ("orders", "identity")
            },
            "connections": {
                role: {"kind": "postgres", "url": url} for role, url in self.dbs.items()
            },
            "secrets": {"customer": "env:CUSTOMER_KEY"},
            "correlation": {"message_fields": ["trace_id"]},
            "strict_correlation": True,
        }
        config["connections"]["orders"]["options"] = {"slot": "commerce_orders"}
        config["connections"]["bus"] = {"kind": "nats", "url": self.bus}
        (self.root / "environments/lab.yaml").write_text(yaml.safe_dump(config))

    async def tool(self, name, **args):
        answer = await asyncio.wait_for(self.session.call_tool(name, args), timeout=100)
        if answer.is_error:
            raise RuntimeError(f"{name} failed: {answer.content[0].text[:250]}")
        return json.loads(answer.content[0].text)

    @asynccontextmanager
    async def server(self):
        parameters = StdioServerParameters(
            command=sys.executable,
            args=["-m", "qa_mcp.server"],
            env={
                "QA_MCP_CONFIG_ROOTS": str(self.root),
                "QA_MCP_REPORTS": str(self.root / "reports"),
                "QA_MCP_ALLOW_EXAMPLES": "0",
                "CUSTOMER_KEY": self.env["CUSTOMER_KEY"],
                "QA_MCP_QUEUE": "memory",
            },
        )
        async with stdio_client(parameters) as (r, w), ClientSession(r, w) as session:
            await session.initialize()
            self.session = session
            health = await self.tool("health")
            assert health["status"] == "ok" and not health["restart_required"]
            assert (await self.tool("readiness"))["ready"]
            self.report.setdefault("servers", []).append(health)
            yield

    async def run(self, name, steps, expected="PASS"):
        path = self.root / f"scenarios/{name}.yaml"
        plan = {"scenario": name, "steps": steps}
        if expected != "PASS":
            from checks import LOGOUT

            plan["teardown"] = [LOGOUT]
        path.write_text(yaml.safe_dump(plan))
        result = await self.tool("run_scenario", env="lab", scenario_path=name)
        if not result.get("steps"):
            raise RuntimeError(str(result.get("error", "missing scenario results"))[:350])
        actual = result["steps"][min(len(result["steps"]), len(steps)) - 1]["verdict"]
        ok = (
            actual == expected
            and len(result["steps"]) == len(steps) + len(plan.get("teardown", []))
            and (expected == "PASS" or result["steps"][-1]["ok"])
            and result["ok"] == (expected == "PASS")
        )
        self.report["cases"].append(
            {
                "name": name,
                "expected": expected,
                "actual": actual,
                "ok": ok,
                "plan": plan,
                "result": result,
            }
        )
        print(name, actual, round(result["duration_ms"]), "ms", flush=True)
        if not ok:
            raise AssertionError(
                (name, expected, actual, [s["failures"] for s in result["steps"] if not s["ok"]])
            )
        return result


async def main():
    from checks import exercise
    from summary import render

    if not __debug__:
        raise RuntimeError("The evidence checks require Python assertions enabled")
    with tempfile.TemporaryDirectory(prefix="commerce-") as tmp:
        lab = Lab(Path(tmp))
        output = HERE.parents[1] / "reports" / lab.project
        output.mkdir(parents=True)
        print("Report:", output, flush=True)
        try:
            lab.compose("up", "--no-build", "-d", "--wait", "--wait-timeout", "100")
            lab.configure()
            async with lab.server():
                pass
            async with lab.server():
                assert (
                    lab.report["servers"][0]["started_at"] != lab.report["servers"][1]["started_at"]
                )
                await exercise(lab)
                lab.report["after"] = await lab.tool("health")
                assert not lab.report["after"]["degraded"]
            lab.report["complete"] = True
        except Exception:
            print(lab.compose("ps", "--format", "{{.Service}} {{.Health}}"))
            print(lab.compose("logs", "--tail", "6", "--no-color")[-2500:])
            raise
        finally:
            lab.compose("down", "--volumes", "--timeout", "3")
            lab.report["ended"] = datetime.now(UTC).isoformat()
            text = json.dumps(lab.report, indent=2)
            for key in ("CUSTOMER_KEY", "OBSERVER", "DB_ADMIN"):
                text = text.replace(lab.env[key], "***")
            (output / "results.json").write_text(text)
            if lab.report.get("complete"):
                (output / "summary.md").write_text(render(json.loads(text)))


if __name__ == "__main__":
    asyncio.run(main())
