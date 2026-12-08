"""Persists run progress. Every call commits on its own, so a crashed run stays visible."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import Engine, String, cast, func, select
from sqlalchemy.orm import Session, selectinload, sessionmaker

from dataflow.quality.checks import CheckResult
from dataflow.tracking.models import PipelineRun, QualityResult, RunStatus, StepRun


class RunTracker:
    def __init__(self, engine: Engine) -> None:
        self._sessions = sessionmaker(engine, expire_on_commit=False)

    def _session(self) -> Session:
        return self._sessions()

    # ---------------------------------------------------------------- writes
    def start(self, pipeline: str, mode: str, sha256: str, dry_run: bool) -> uuid.UUID:
        run = PipelineRun(
            id=uuid.uuid4(),
            pipeline=pipeline,
            mode=mode,
            pipeline_sha256=sha256,
            dry_run=dry_run,
            status=RunStatus.RUNNING,
            started_at=datetime.now(UTC),
        )
        with self._session() as session, session.begin():
            session.add(run)
        return run.id

    def record_step(
        self,
        run_id: uuid.UUID,
        *,
        ordinal: int,
        stage: str,
        name: str,
        succeeded: bool,
        rows_in: int | None,
        rows_out: int | None,
        duration_ms: int,
        details: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> None:
        with self._session() as session, session.begin():
            session.add(
                StepRun(
                    run_id=run_id,
                    ordinal=ordinal,
                    stage=stage,
                    name=name[:120],
                    succeeded=succeeded,
                    rows_in=rows_in,
                    rows_out=rows_out,
                    duration_ms=duration_ms,
                    details=details or {},
                    error=error,
                )
            )

    def record_checks(self, run_id: uuid.UUID, results: Sequence[CheckResult]) -> None:
        with self._session() as session, session.begin():
            session.add_all(
                QualityResult(
                    run_id=run_id,
                    name=r.name[:120],
                    check_type=r.type,
                    column_name=r.column,
                    severity=r.severity,
                    passed=r.passed,
                    failed_rows=r.failed_rows,
                    action=r.action,
                    details=r.details,
                )
                for r in results
            )

    def finish(
        self,
        run_id: uuid.UUID,
        *,
        status: RunStatus,
        rows_extracted: int | None,
        rows_loaded: int | None,
        rows_rejected: int | None,
        failed_stage: str | None = None,
        error: str | None = None,
        report_path: str | None = None,
    ) -> PipelineRun:
        with self._session() as session, session.begin():
            run = session.get_one(PipelineRun, run_id)
            run.status = status
            run.finished_at = datetime.now(UTC)
            run.duration_ms = int((run.finished_at - run.started_at).total_seconds() * 1000)
            run.rows_extracted = rows_extracted
            run.rows_loaded = rows_loaded
            run.rows_rejected = rows_rejected
            run.failed_stage = failed_stage
            run.error = error
            run.report_path = report_path
        return run

    # ----------------------------------------------------------------- reads
    def list_runs(
        self, pipeline: str | None = None, limit: int = 20
    ) -> tuple[Sequence[PipelineRun], int]:
        query = select(PipelineRun)
        count = select(func.count()).select_from(PipelineRun)
        if pipeline:
            query = query.where(PipelineRun.pipeline == pipeline)
            count = count.where(PipelineRun.pipeline == pipeline)
        with self._session() as session:
            runs = session.scalars(query.order_by(PipelineRun.started_at.desc()).limit(limit)).all()
            total = session.scalar(count) or 0
        return runs, total

    def find_run(self, reference: str) -> PipelineRun | None:
        """Accepts a full run id or an unambiguous prefix of at least 6 characters."""
        reference = reference.strip().lower()
        try:
            return self.get_run(uuid.UUID(reference))
        except ValueError:
            pass
        if len(reference) < 6 or not all(c in "0123456789abcdef-" for c in reference):
            return None
        with self._session() as session:
            ids = session.scalars(
                select(PipelineRun.id)
                .where(cast(PipelineRun.id, String).startswith(reference, autoescape=True))
                .limit(2)
            ).all()
        return self.get_run(ids[0]) if len(ids) == 1 else None

    def get_run(self, run_id: uuid.UUID) -> PipelineRun | None:
        with self._session() as session:
            return session.scalar(
                select(PipelineRun)
                .where(PipelineRun.id == run_id)
                .options(selectinload(PipelineRun.steps), selectinload(PipelineRun.checks))
            )
