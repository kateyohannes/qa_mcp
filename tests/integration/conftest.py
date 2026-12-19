"""Integration tests share one watcher hub, and each test gets a new event loop."""

import pytest


@pytest.fixture(autouse=True)
async def _close_watchers() -> object:
    yield
    from qa_mcp.watchers.hub import close_hub

    await close_hub()
