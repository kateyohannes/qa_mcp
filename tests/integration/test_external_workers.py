"""Two external qa-worker processes share qa:jobs and reclaim a dead worker's job."""

import asyncio
import os
import subprocess
import sys
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from qa_mcp.engine.runs import get_engine
from qa_mcp.paths import project_root, run_dir

pytestmark = pytest.mark.integration


class _Slow(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/openapi.json":
            body = (
                b'{"openapi":"3.0.0","info":{"title":"edge","version":"1"},'
                b'"paths":{"/work":{"get":{"responses":{"200":{"description":"ok"}}}}}}'
            )
        else:
            import time

            time.sleep(0.6)
            body = b'{"ok":true}'
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: object) -> None:
        del fmt, args


async def test_two_workers_finish_and_reclaim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Slow)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    scenarios = tmp_path / "scenarios"
    scenarios.mkdir()
    for index in range(50):
        (scenarios / f"s{index:02d}.yaml").write_text(
            "scenario: ping\nsteps:\n  - name: ping\n    call: GET /work\n"
            "    service: edge\n    expect:\n      status: 200\n",
            encoding="utf-8",
        )
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        "suite: workers\ninclude:\n  paths: ['scenarios/s*.yaml']\nconcurrency: 1\n"
        "timeout_per_scenario: 30s\n",
        encoding="utf-8",
    )
    env_path = tmp_path / "env.yaml"
    env_path.write_text(
        f"name: workers\nbase_urls:\n  edge: http://127.0.0.1:{port}\nconnections: {{}}\n",
        encoding="utf-8",
    )
    database = tmp_path / "qa.db"
    reports = tmp_path / "reports"
    reports.mkdir()
    stream = f"qa:jobs:{uuid.uuid4().hex}"
    monkeypatch.setenv("QA_MCP_QUEUE", "redis")
    monkeypatch.setenv("QA_MCP_EXECUTION", "external")
    monkeypatch.setenv("QA_MCP_DB", f"sqlite+aiosqlite:///{database}")
    monkeypatch.setenv("QA_MCP_REPORTS", str(reports))
    monkeypatch.setenv("QA_MCP_SANDBOX_ROOTS", str(tmp_path))
    monkeypatch.setenv("QA_MCP_JOB_STREAM", stream)
    monkeypatch.setenv("QA_MCP_CLAIM_IDLE_MS", "400")
    monkeypatch.setenv("QA_MCP_ALLOW_EXAMPLES", "1")
    import qa_mcp.engine.runs as runs

    runs._engine = None
    child_env = os.environ.copy()
    command = [
        sys.executable,
        "-c",
        "import sys; sys.argv=['qa-worker','--concurrency','1'];"
        "from qa_mcp.engine.worker import main; main()",
    ]
    workers = await asyncio.to_thread(_spawn, command, child_env)
    try:
        engine = get_engine()
        started = await engine.start(str(suite), str(env_path), "test")
        run_id = str(started["run_id"])
        await asyncio.sleep(1.2)
        await asyncio.to_thread(workers[0].kill)
        await asyncio.wait_for(engine._drives[run_id], timeout=90)
        rows = await engine.store.scenarios(run_id)
        assert len(rows) == 50
        assert len({row["id"] for row in rows}) == 50
        assert all(row["ok"] for row in rows)
        assert (run_dir(run_id) / "report.html").is_file()
    finally:
        await asyncio.to_thread(_stop, server, workers)
        runs._engine = None


def _spawn(command: list[str], env: dict[str, str]) -> list[subprocess.Popen[bytes]]:
    return [subprocess.Popen(command, env=env, cwd=str(project_root())) for _ in range(2)]


def _stop(server: ThreadingHTTPServer, workers: list[subprocess.Popen[bytes]]) -> None:
    server.shutdown()
    for worker in workers:
        if worker.poll() is None:
            worker.kill()
        worker.wait(timeout=10)
