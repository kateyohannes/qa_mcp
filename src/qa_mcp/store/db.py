"""SQLite result store. The same models move to Postgres in Phase 7."""

import asyncio
import os
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import JSON, DateTime, ForeignKey, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from qa_mcp.paths import reports_root


class Base(DeclarativeBase):
    # Timestamps are written timezone-aware (UTC). Postgres needs TIMESTAMPTZ for that (asyncpg
    # refuses aware values in a plain TIMESTAMP); SQLite stores both the same way.
    type_annotation_map = {datetime: DateTime(timezone=True)}


class RunRow(Base):
    __tablename__ = "runs"

    id: Mapped[str] = mapped_column(primary_key=True)
    suite: Mapped[str]
    env: Mapped[str]
    status: Mapped[str]
    git_sha: Mapped[str | None]
    started_at: Mapped[datetime | None]
    finished_at: Mapped[datetime | None]
    totals: Mapped[dict[str, Any] | None] = mapped_column(JSON)
    triggered_by: Mapped[str | None]


class ScenarioResultRow(Base):
    __tablename__ = "scenario_results"

    id: Mapped[str] = mapped_column(primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("runs.id"))
    scenario: Mapped[str]
    ok: Mapped[bool]
    duration_ms: Mapped[float]
    worker: Mapped[str | None]
    error: Mapped[str | None]


class StepResultRow(Base):
    __tablename__ = "step_results"

    id: Mapped[str] = mapped_column(primary_key=True)
    scenario_result_id: Mapped[str] = mapped_column(ForeignKey("scenario_results.id"))
    idx: Mapped[int]
    name: Mapped[str]
    ok: Mapped[bool]
    status: Mapped[int | None]
    elapsed_ms: Mapped[float]
    trace_id: Mapped[str | None]
    failures: Mapped[list[Any] | None] = mapped_column(JSON)
    request: Mapped[dict[str, Any] | None] = mapped_column(JSON)
    response_excerpt: Mapped[str | None]
    effects: Mapped[list[Any] | None] = mapped_column(JSON)
    journey: Mapped[list[Any] | None] = mapped_column(JSON, nullable=True)


class ArtifactRow(Base):
    __tablename__ = "artifacts"

    id: Mapped[str] = mapped_column(primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("runs.id"))
    kind: Mapped[str]
    path: Mapped[str]


class ScenarioHistoryRow(Base):
    __tablename__ = "scenario_history"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    scenario: Mapped[str]
    env: Mapped[str]
    git_sha: Mapped[str]
    run_id: Mapped[str]
    ok: Mapped[bool]
    ts: Mapped[datetime]


class PerfBaselineRow(Base):
    __tablename__ = "perf_baselines"

    env: Mapped[str] = mapped_column(primary_key=True)
    load_test: Mapped[str] = mapped_column(primary_key=True)
    step: Mapped[str] = mapped_column(primary_key=True)
    p95_ms: Mapped[float]
    rps: Mapped[float]
    error_rate: Mapped[float]
    run_id: Mapped[str]
    created_at: Mapped[datetime]


def default_db_url() -> str:
    override = os.environ.get("QA_MCP_DB")
    if override:
        return override
    path = reports_root() / "qa.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    return f"sqlite+aiosqlite:///{path}"


class Store:
    def __init__(self, url: str | None = None) -> None:
        self.url = url or default_db_url()
        connect_args = {"timeout": 30} if self.url.startswith("sqlite") else {}
        self.engine = create_async_engine(self.url, connect_args=connect_args)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self._write = asyncio.Lock()

    async def unfinished_runs(self) -> list[dict[str, Any]]:
        """Runs still queued or running (no finish time)."""
        async with self.sessions() as session:
            result = await session.execute(select(RunRow).where(RunRow.finished_at.is_(None)))
            return [_run_dict(row) for row in result.scalars()]

    async def ping(self) -> None:
        """Raise when the store database cannot be reached."""
        async with self.engine.connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def init(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            if self.url.startswith("sqlite"):
                rows = await conn.exec_driver_sql("PRAGMA table_info(step_results)")
                columns = {str(tuple(row)[1]) for row in rows}
                if "effects" not in columns:
                    await conn.exec_driver_sql("ALTER TABLE step_results ADD COLUMN effects JSON")
                if "journey" not in columns:
                    await conn.exec_driver_sql("ALTER TABLE step_results ADD COLUMN journey JSON")
            else:
                for column in ("effects", "journey"):
                    await conn.exec_driver_sql(
                        f"ALTER TABLE step_results ADD COLUMN IF NOT EXISTS {column} JSON"
                    )

    async def create_run(
        self,
        run_id: str,
        *,
        suite: str,
        env: str,
        total: int,
        triggered_by: str,
        git_sha: str | None,
        owner: str | None = None,
    ) -> None:
        now = datetime.now(UTC)
        totals: dict[str, object] = {"total": total, "passed": 0, "failed": 0}
        if owner:
            totals["owner"] = owner
        async with self._write, self.sessions() as session:
            session.add(
                RunRow(
                    id=run_id,
                    suite=suite,
                    env=env,
                    status="queued",
                    git_sha=git_sha,
                    started_at=now,
                    finished_at=None,
                    totals=totals,
                    triggered_by=triggered_by,
                )
            )
            await session.commit()

    async def claim_finish(self, run_id: str, status: str) -> bool:
        """Set the final status once. A second caller leaves the row alone."""
        # One conditional UPDATE, so two processes sharing a Postgres store cannot both win.
        async with self._write, self.sessions() as session:
            result = await session.execute(
                update(RunRow)
                .where(RunRow.id == run_id, RunRow.finished_at.is_(None))
                .values(status=status, finished_at=datetime.now(UTC))
            )
            await session.commit()
            return bool(getattr(result, "rowcount", 0))

    async def set_status(self, run_id: str, status: str, *, finished: bool = False) -> None:
        async with self._write, self.sessions() as session:
            run = await session.get(RunRow, run_id)
            if run is None:
                raise KeyError(run_id)
            if run.status == "cancelled" and status != "cancelled":
                return
            run.status = status
            if finished:
                run.finished_at = datetime.now(UTC)
            await session.commit()

    async def add_scenario(
        self,
        *,
        scenario_id: str,
        run_id: str,
        scenario: str,
        ok: bool,
        duration_ms: float,
        worker: str,
        error: str | None,
        steps: list[dict[str, Any]],
    ) -> None:
        async with self._write, self.sessions() as session:
            session.add(
                ScenarioResultRow(
                    id=scenario_id,
                    run_id=run_id,
                    scenario=scenario,
                    ok=ok,
                    duration_ms=duration_ms,
                    worker=worker,
                    error=error,
                )
            )
            for index, step in enumerate(steps):
                session.add(
                    StepResultRow(
                        id=f"{scenario_id}:{index}",
                        scenario_result_id=scenario_id,
                        idx=index,
                        name=str(step.get("name") or ""),
                        ok=bool(step.get("ok")),
                        status=step.get("status"),
                        elapsed_ms=float(step.get("elapsed_ms") or 0),
                        trace_id=step.get("trace_id"),
                        failures=step.get("failures") or [],
                        request=step.get("request") or {},
                        response_excerpt=step.get("response_excerpt"),
                        effects=step.get("effects") or [],
                        journey=step.get("journey") or [],
                    )
                )
            run = await session.get(RunRow, run_id)
            if run is not None:
                session.add(
                    ScenarioHistoryRow(
                        scenario=scenario,
                        env=run.env,
                        git_sha=run.git_sha or "",
                        run_id=run_id,
                        ok=ok,
                        ts=datetime.now(UTC),
                    )
                )
            await session.commit()

    async def has_scenario(self, scenario_id: str) -> bool:
        async with self.sessions() as session:
            return await session.get(ScenarioResultRow, scenario_id) is not None

    async def recent_history(
        self, scenario: str, env: str, limit: int = 20
    ) -> list[tuple[bool, str]]:
        async with self.sessions() as session:
            result = await session.execute(
                select(ScenarioHistoryRow)
                .where(ScenarioHistoryRow.scenario == scenario, ScenarioHistoryRow.env == env)
                .order_by(ScenarioHistoryRow.id.desc())
                .limit(limit)
            )
            rows = list(result.scalars())
        rows.reverse()
        return [(row.ok, row.git_sha) for row in rows]

    async def update_totals(self, run_id: str, **fields: object) -> None:
        async with self._write, self.sessions() as session:
            run = await session.get(RunRow, run_id)
            if run is None:
                return
            totals = dict(run.totals or {})
            totals.update(fields)
            run.totals = totals
            await session.commit()

    async def baselines(self, env: str, load_test: str) -> dict[str, dict[str, float]]:
        async with self.sessions() as session:
            result = await session.execute(
                select(PerfBaselineRow).where(
                    PerfBaselineRow.env == env,
                    PerfBaselineRow.load_test == load_test,
                )
            )
            return {
                row.step: {"p95_ms": row.p95_ms, "rps": row.rps, "error_rate": row.error_rate}
                for row in result.scalars()
            }

    async def upsert_baseline(
        self,
        *,
        env: str,
        load_test: str,
        step: str,
        p95_ms: float,
        rps: float,
        error_rate: float,
        run_id: str,
    ) -> None:
        async with self._write, self.sessions() as session:
            result = await session.execute(
                select(PerfBaselineRow).where(
                    PerfBaselineRow.env == env,
                    PerfBaselineRow.load_test == load_test,
                    PerfBaselineRow.step == step,
                )
            )
            row = result.scalar_one_or_none()
            if row is None:
                session.add(
                    PerfBaselineRow(
                        env=env,
                        load_test=load_test,
                        step=step,
                        p95_ms=p95_ms,
                        rps=rps,
                        error_rate=error_rate,
                        run_id=run_id,
                        created_at=datetime.now(UTC),
                    )
                )
            else:
                row.p95_ms = p95_ms
                row.rps = rps
                row.error_rate = error_rate
                row.run_id = run_id
                row.created_at = datetime.now(UTC)
            await session.commit()

    async def add_artifact(self, artifact_id: str, run_id: str, kind: str, path: str) -> None:
        async with self._write, self.sessions() as session:
            session.add(ArtifactRow(id=artifact_id, run_id=run_id, kind=kind, path=path))
            await session.commit()

    async def get_run(self, run_id: str) -> dict[str, Any]:
        async with self.sessions() as session:
            run = await session.get(RunRow, run_id)
            if run is None:
                raise KeyError(run_id)
            return _run_dict(run)

    async def scenarios(self, run_id: str) -> list[dict[str, Any]]:
        async with self.sessions() as session:
            result = await session.execute(
                select(ScenarioResultRow).where(ScenarioResultRow.run_id == run_id)
            )
            return [_scenario_dict(row) for row in result.scalars()]

    async def steps_for(self, scenario_id: str) -> list[dict[str, Any]]:
        async with self.sessions() as session:
            result = await session.execute(
                select(StepResultRow)
                .where(StepResultRow.scenario_result_id == scenario_id)
                .order_by(StepResultRow.idx)
            )
            return [_step_dict(row) for row in result.scalars()]


def _run_dict(run: RunRow) -> dict[str, Any]:
    return {
        "id": run.id,
        "suite": run.suite,
        "env": run.env,
        "status": run.status,
        "git_sha": run.git_sha,
        "started_at": _aware(run.started_at),
        "finished_at": _aware(run.finished_at),
        "totals": run.totals or {},
        "triggered_by": run.triggered_by,
    }


def _aware(value: datetime | None) -> datetime | None:
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=UTC)


def _scenario_dict(row: ScenarioResultRow) -> dict[str, Any]:
    return {
        "id": row.id,
        "run_id": row.run_id,
        "scenario": row.scenario,
        "ok": row.ok,
        "duration_ms": row.duration_ms,
        "worker": row.worker,
        "error": row.error,
    }


def _step_dict(row: StepResultRow) -> dict[str, Any]:
    return {
        "id": row.id,
        "name": row.name,
        "ok": row.ok,
        "status": row.status,
        "elapsed_ms": row.elapsed_ms,
        "trace_id": row.trace_id,
        "failures": row.failures or [],
        "effects": row.effects or [],
        "journey": row.journey or [],
        "request": row.request or {},
        "response_excerpt": row.response_excerpt or "",
    }


def session_factory(store: Store) -> async_sessionmaker[AsyncSession]:
    return store.sessions
