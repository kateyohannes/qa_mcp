"""Is the agent blocked from approving its own requests?

Approvals are confirmed with `qa-mcp-cli approve`, which needs a terminal. An agent's shell tool
usually has none, but the documented guard is a Claude Code deny rule for `qa-mcp-cli approve`
and `qa-mcp-cli pending`. This module looks for those rules in the settings files Claude Code
reads, so `readiness` can warn when they are missing. It never changes any setting.
"""

import json
import os
import sys
from pathlib import Path
from typing import Any

COMMANDS = ("approve", "pending")


def settings_files(cwd: Path | None = None) -> list[Path]:
    """Claude Code settings files that can hold deny rules, most global first."""
    home = Path.home() / ".claude"
    files: list[Path] = []
    if sys.platform == "darwin":
        files.append(Path("/Library/Application Support/ClaudeCode/managed-settings.json"))
    elif sys.platform.startswith("linux"):
        files.append(Path("/etc/claude-code/managed-settings.json"))
    files += [home / "settings.json", home / "settings.local.json"]
    projects = {Path(cwd or Path.cwd())}
    if os.environ.get("CLAUDE_PROJECT_DIR"):
        projects.add(Path(os.environ["CLAUDE_PROJECT_DIR"]))
    for project in sorted(projects):
        files += [
            project / ".claude" / "settings.json",
            project / ".claude" / "settings.local.json",
        ]
    return files


def _deny_rules(path: Path) -> list[str]:
    try:
        data: Any = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    permissions = data.get("permissions") if isinstance(data, dict) else None
    deny = permissions.get("deny") if isinstance(permissions, dict) else None
    return [rule for rule in deny or [] if isinstance(rule, str)]


def check(cwd: Path | None = None) -> dict[str, Any]:
    """`ok` when deny rules cover both `qa-mcp-cli approve` and `qa-mcp-cli pending`."""
    covered: dict[str, list[str]] = {command: [] for command in COMMANDS}
    for path in settings_files(cwd):
        for rule in _deny_rules(path):
            for command in COMMANDS:
                if rule.startswith("Bash(") and f"qa-mcp-cli {command}" in rule:
                    covered[command].append(str(path))
    missing = [command for command, where in covered.items() if not where]
    result: dict[str, Any] = {
        "ok": not missing,
        "found_in": sorted({path for where in covered.values() for path in where}),
    }
    if missing:
        result["missing"] = [f"Bash(qa-mcp-cli {command}:*)" for command in missing]
        result["hint"] = (
            "add these to permissions.deny in ~/.claude/settings.json so the agent cannot "
            "approve its own requests (see README, Approvals)"
        )
    return result
