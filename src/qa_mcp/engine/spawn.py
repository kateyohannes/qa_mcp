"""#16: QA_MCP_EXECUTION=spawn starts local `qa-worker` processes, so suite runs leave the MCP
server process (which keeps the stdio session and the watchers responsive).

Needs Redis (the shared job stream). Without Redis the engine falls back to in-process
execution and says so in the start_run result. Workers are stopped when the server exits.
"""

import asyncio
import atexit
import os
import sys
from pathlib import Path

from qa_mcp.paths import reports_root


class WorkerPool:
    def __init__(self) -> None:
        self.procs: list[asyncio.subprocess.Process] = []
        self._registered = False

    def alive(self) -> int:
        self.procs = [proc for proc in self.procs if proc.returncode is None]
        return len(self.procs)

    async def ensure(self, count: int, concurrency: int) -> list[int]:
        """Start workers until `count` are alive. Returns the pids started now."""
        started: list[int] = []
        logs = reports_root() / "workers"
        logs.mkdir(parents=True, exist_ok=True)
        while self.alive() < count:
            index = len(self.procs)
            # The child process writes to this file for its whole life.
            log = await asyncio.to_thread(open, Path(logs) / f"worker-{index}.log", "ab")
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "qa_mcp.engine.worker",
                "--concurrency",
                str(concurrency),
                env={**os.environ, "QA_MCP_EXECUTION": "external"},
                stdout=log,
                stderr=log,
            )
            self.procs.append(proc)
            started.append(proc.pid)
        if not self._registered:
            atexit.register(self.terminate)
            self._registered = True
        return started

    def terminate(self) -> None:
        for proc in self.procs:
            if proc.returncode is None:
                try:
                    proc.terminate()
                except ProcessLookupError:
                    pass

    async def stop(self) -> None:
        self.terminate()
        for proc in self.procs:
            try:
                await asyncio.wait_for(proc.wait(), timeout=5)
            except TimeoutError:
                proc.kill()
        self.procs.clear()


POOL = WorkerPool()


def spawn_settings() -> tuple[int, int]:
    """(workers, concurrency per worker) from QA_MCP_SPAWN_WORKERS / QA_MCP_SPAWN_CONCURRENCY."""
    workers = max(1, int(os.environ.get("QA_MCP_SPAWN_WORKERS", "2")))
    concurrency = max(1, int(os.environ.get("QA_MCP_SPAWN_CONCURRENCY", "20")))
    return workers, concurrency
