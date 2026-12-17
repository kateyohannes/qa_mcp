"""A scenario is flaky only when it both passes and fails on the same git SHA."""

from typing import Any


def flaky_label(rows: list[tuple[bool, str]]) -> dict[str, Any] | None:
    by_sha: dict[str, list[bool]] = {}
    for ok, sha in rows[-20:]:
        by_sha.setdefault(sha, []).append(ok)
    for sha, outcomes in by_sha.items():
        if any(outcomes) and not all(outcomes):
            fails = sum(1 for ok in outcomes if not ok)
            return {
                "flaky": True,
                "flip_rate": round(fails / len(outcomes), 3),
                "git_sha": sha,
            }
    return None


async def attach_flaky(
    store: Any, run_id: str, groups: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Label groups from the last 20 results of each scenario on this run's environment."""
    try:
        run = await store.get_run(run_id)
    except KeyError:
        return label_groups(groups, {})
    env = str(run.get("env") or "")
    labels: dict[str, dict[str, Any]] = {}
    names = {
        name for group in groups for name in (group.get("scenarios") or []) if isinstance(name, str)
    }
    for name in names:
        found = flaky_label(await store.recent_history(name, env))
        if found is not None:
            labels[name] = found
    return label_groups(groups, labels)


def label_groups(
    groups: list[dict[str, Any]], labels: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    labeled: list[dict[str, Any]] = []
    for group in groups:
        copy = dict(group)
        scenarios = copy.get("scenarios")
        names = scenarios if isinstance(scenarios, list) else []
        match = next((labels[name] for name in names if name in labels), None)
        if match is not None:
            copy["flaky"] = True
            copy["flip_rate"] = match["flip_rate"]
        else:
            copy["flaky"] = False
        labeled.append(copy)
    return labeled
