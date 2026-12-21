"""Jenkins entrypoint. Same engine as the MCP tools, no AI in the loop."""

# ruff: noqa: B008

import asyncio
import getpass
import shutil
import sys
from pathlib import Path

import typer

from qa_mcp.engine.runs import get_engine
from qa_mcp.paths import run_dir

app = typer.Typer(add_completion=False, no_args_is_help=True)


@app.command()
def run(
    suite: str = typer.Option(..., "--suite"),
    env: str = typer.Option(..., "--env"),
    junit: Path | None = typer.Option(None, "--junit"),
    html: Path | None = typer.Option(None, "--html"),
    fail_on_error: bool = typer.Option(False, "--fail-on-error"),
) -> None:
    """Run a suite and wait. Exit 0 passed, 1 test failures, 2 engine errors."""
    raise typer.Exit(asyncio.run(_run(suite, env, junit, html, fail_on_error)))


@app.command()
def pending() -> None:
    """Print pending approval codes. Requires a terminal. Not an MCP tool."""
    from qa_mcp.approvals import find_sync, stores

    if not sys.stdin.isatty():
        typer.echo("pending requires a terminal", err=True)
        raise typer.Exit(2)
    rows = find_sync()
    if not rows:
        typer.echo("no pending approvals in:")
        for store in stores():
            typer.echo(f"  {store}")
        typer.echo("Expecting one? Run this in the project's folder (approvals last 15 minutes).")
        return
    for store, row in rows:
        typer.echo(f"{row['id']} {row['action']} {row['target']} code={row['code']}")
        typer.echo(f"  store: {store}")


@app.command()
def approve(approval_id: str) -> None:
    """Confirm one approval by typing its code. Requires a terminal."""
    from qa_mcp.approvals import approve_sync, find_sync

    if not sys.stdin.isatty():
        typer.echo("approve requires a terminal", err=True)
        raise typer.Exit(2)
    found = find_sync(approval_id)
    if not found:
        typer.echo("unknown approval (try again in the project's folder)", err=True)
        raise typer.Exit(2)
    store, row = found[0]
    typer.echo(f"action: {row['action']}")
    typer.echo(f"target: {row['target']}")
    code = input("approval code: ")
    try:
        approve_sync(approval_id, code, getpass.getuser(), store)
    except PermissionError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(2) from exc
    typer.echo(f"approved {approval_id}")


@app.command()
def doctor() -> None:
    """Check that Claude Code deny rules block `qa-mcp-cli approve` / `pending`. Exit 1 if not."""
    from qa_mcp.approval_guard import check

    result = check()
    if result["ok"]:
        typer.echo(f"approval guard ok ({', '.join(result['found_in'])})")
        return
    typer.echo("approval guard MISSING: add to permissions.deny in ~/.claude/settings.json:")
    for rule in result["missing"]:
        typer.echo(f"  {rule}")
    raise typer.Exit(1)


@app.command()
def drift(env: str = typer.Option(..., "--env")) -> None:
    """Report service-map drift. Exit 1 when anything is missing."""
    raise typer.Exit(asyncio.run(_drift(env)))


@app.command()
def soak(seconds: float = typer.Option(86400, "--seconds")) -> None:
    """Sample this process RSS while it loops. Exit 1 if memory grows more than 10%."""
    from qa_mcp.ops.soak import run_soak

    result = run_soak(seconds)
    grew = bool(result["grew"])
    samples = result["samples"]
    count = len(samples) if isinstance(samples, list) else 0
    typer.echo(f"soak seconds={seconds:g} samples={count} grew={grew}")
    raise typer.Exit(1 if grew else 0)


@app.command()
def prune(
    keep_days: int = typer.Option(14, "--keep-days"),
    keep_last: int = typer.Option(50, "--keep-last"),
    dry_run: bool = typer.Option(False, "--dry-run"),
) -> None:
    """Delete old run reports. Baselines, pending patches, and live runs stay."""
    from qa_mcp.reports.prune import prune_reports

    result = prune_reports(keep_days=keep_days, keep_last=keep_last, dry_run=dry_run)
    deleted = result["deleted"]
    count = len(deleted) if isinstance(deleted, list) else 0
    typer.echo(f"prune deleted={count} dry_run={dry_run}")
    if result.get("skipped"):
        typer.echo(f"nothing deleted: {result['skipped']}", err=True)
        raise typer.Exit(1)


@app.command()
def status(run_id: str) -> None:
    """Print done / passed / failed / remaining for a run."""
    raise typer.Exit(asyncio.run(_status(run_id)))


async def _run(
    suite: str, env: str, junit: Path | None, html: Path | None, fail_on_error: bool
) -> int:
    engine = get_engine()
    try:
        started = await engine.start(suite, env, triggered_by="cli")
        await engine.wait(started["run_id"])
        snapshot = await engine.status(started["run_id"])
    except Exception as exc:
        typer.echo(str(exc), err=True)
        return 2
    directory = run_dir(started["run_id"])
    _copy(directory / "report.junit.xml", junit)
    _copy(directory / "report.html", html)
    typer.echo(
        f"{snapshot['run_id']} {snapshot['status']} {snapshot['passed']}/{snapshot['total']} passed"
    )
    if snapshot["status"] == "passed":
        return 0
    if snapshot["status"] in {"failed", "cancelled"} or fail_on_error:
        return 1
    return 2


async def _drift(env: str) -> int:
    from qa_mcp.gitwatch.drift import check_drift

    try:
        result = await check_drift(env)
    except Exception as exc:
        typer.echo(str(exc), err=True)
        return 2
    mismatches = result.get("mismatches")
    count = len(mismatches) if isinstance(mismatches, list) else 0
    typer.echo(f"drift mismatches={count}")
    return 0 if result.get("ok") else 1


async def _status(run_id: str) -> int:
    try:
        snapshot = await get_engine().status(run_id)
    except Exception as exc:
        typer.echo(str(exc), err=True)
        return 2
    typer.echo(
        f"{snapshot['status']} done={snapshot['done']} passed={snapshot['passed']} "
        f"failed={snapshot['failed']} remaining={snapshot['remaining']} "
        f"elapsed_s={snapshot['elapsed_s']} eta_s={snapshot['eta_s']}"
    )
    return 0


def _copy(source: Path, destination: Path | None) -> None:
    if destination is None or not source.is_file():
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
