"""Worker pool entry. The loop lives on Engine so cancel, limits, and the store stay together.

Phase 7 swaps InProcessQueue for Redis or NATS. Workers keep the same job shape.
"""

from qa_mcp.engine.runs import Engine

__all__ = ["Engine"]
