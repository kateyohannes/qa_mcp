"""MCP entrypoint. Tools stay deterministic; the agent plans and reads results."""

from mcp.server.mcpserver import MCPServer

from qa_mcp import __version__
from qa_mcp.config.validate import validate_scenario_text, validate_service_map_text

# mcp 2 renamed FastMCP to MCPServer. stdio is still the default transport.
mcp = MCPServer("qa-mcp", version=__version__)


@mcp.tool()
def health() -> dict[str, str]:
    """Return qa-mcp version and status."""
    return {"status": "ok", "version": __version__}


@mcp.tool()
def validate_scenario(yaml_text: str) -> dict[str, object]:
    """Validate a scenario YAML document. Returns ok or errors with field paths."""
    return validate_scenario_text(yaml_text)


@mcp.tool()
def validate_service_map(yaml_text: str) -> dict[str, object]:
    """Validate a service map YAML document. Returns ok or errors with field paths."""
    return validate_service_map_text(yaml_text)


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
