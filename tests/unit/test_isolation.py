"""Unit tests stay off Redis and off the real reports tree."""

import os
from pathlib import Path

from qa_mcp.paths import project_root, reports_root


def test_unit_queue_is_memory_and_reports_stay_in_tmp() -> None:
    assert os.environ["QA_MCP_QUEUE"] == "memory"
    root = reports_root().resolve()
    assert root == Path(os.environ["QA_MCP_REPORTS"]).resolve()
    assert root != (project_root() / "reports").resolve()
