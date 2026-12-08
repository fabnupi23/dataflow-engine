"""Executes a pipeline: extract → transform → quality gate → load, tracking every step."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeVar

from sqlalchemy import Engine

from dataflow import __version__
from dataflow.core.config import Settings
from dataflow.core.dataset import Dataset, sandbox
from dataflow.core.errors import DataFlowError, QualityGateError
from dataflow.core.logging import run_id_var
from dataflow.io.sinks import write_sink
from dataflow.io.sources import read_source
from dataflow.pipeline.loader import LoadedPipeline
from dataflow.quality.checks import CheckResult, run_checks
from dataflow.reporting.profile import profile_frame
from dataflow.reporting.report import write_report
from dataflow.steps.elt import fetch, load_raw, run_model
from dataflow.steps.etl import apply_step
from dataflow.tracking.models import RunStatus
from dataflow.tracking.tracker import RunTracker

logger = logging.getLogger(__name__)
T = TypeVar("T")


@dataclass(slots=True)
class RunResult:
    run_id: uuid.UUID
    pipeline: str
    status: RunStatus
    rows_extracted: int | None
    rows_loaded: int | None
    rows_rejected: int | None
    failed_stage: str | None = None
    error: str | None = None
    report_path: Path | None = None
    rejected_path: Path | None = None
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def succeeded(self) -> bool:
        return self.status is RunStatus.SUCCEEDED


@dataclass(slots=True)
class _Context:
    run_id: uuid.UUID
    steps: list[dict[str, Any]] = field(default_factory=list)

    @property
    def next_ordinal(self) -> int:
        return len(self.steps) + 1


class PipelineRunner:
    def __init__(self, settings: Settings, engine: Engine, tracker: RunTracker | None = None):
        self.settings = settings
        self.engine = engine
        self.tracker = tracker or RunTracker(engine)

    # --------------------------------------------------------------- helpers
    def _step(
        self,
        ctx: _Context,
        stage: str,
        name: str,
        rows_in: int | None,
        action: Callable[[], T],
        rows_out: Callable[[T], int | None],
        details: Callable[[T], dict[str, Any]] = lambda _: {},
    ) -> T:
        """Runs one step, timing it and recording the outcome (also on failure)."""
        started = time.perf_counter()
        record: dict[str, Any] = {
            "ordinal": ctx.next_ordinal,
            "stage": stage,
            "name": name,
            "rows_in": rows_in,
        }
        try:
            result = action()
        except Exception as exc:
            record.update(succeeded=False, rows_out=None, details={}, error=str(exc)[:2000])
            raise
        else:
            record.update(
                succeeded=True, rows_out=rows_out(result), details=details(result), error=None
            )
            return result
        finally:
            record["duration_ms"] = int((time.perf_counter() - started) * 1000)
            ctx.steps.append(record)
            self.tracker.record_step(ctx.run_id, **record)
            logger.info(
                "step_finished",
                # "name" is a reserved LogRecord attribute, so the step name is logged as "step".
                extra={
                    "stage": stage,
                    "step": name,
                    "succeeded": record["succeeded"],
                    "rows_out": record["rows_out"],
                },
            )

    # -------------------------------------------------------------- stages
    def _extract(self, ctx: _Context, pipeline: LoadedPipeline) -> dict[str, Dataset]:
        sources: dict[str, Dataset] = {}
        for name, source in pipeline.spec.source_specs().items():
            sources[name] = self._step(
                ctx,
                "extract",
                f"{name} ({source.type})",
                None,
                lambda source=source: read_source(  # type: ignore[misc]
                    source, pipeline.resolve, self.engine, self.settings.warehouse_schema
                ),
                lambda data: data.rows,
                lambda data: {"columns": len(data.frame.columns)},
            )
        return sources

    def _transform(
        self, ctx: _Context, pipeline: LoadedPipeline, sources: dict[str, Dataset]
    ) -> Dataset:
        spec = pipeline.spec
        con = sandbox()
        try:
            if spec.mode == "etl":
                data = sources["source"]
                for step in spec.steps:
                    outcome = self._step(
                        ctx,
                        "transform",
                        step.op,
                        data.rows,
                        lambda step=step, data=data: apply_step(data, step, con),  # type: ignore[misc]
                        lambda o: o.dataset.rows,
                        lambda o: o.details,
                    )
                    data = outcome.dataset
                return data
            total = sum(d.rows for d in sources.values())
            self._step(
                ctx,
                "transform",
                "stage raw sources",
                total,
                lambda: load_raw(con, sources),
                lambda _: total,
            )
            for model in spec.models:
                self._step(
                    ctx,
                    "transform",
                    f"model {model.name}",
                    None,
                    lambda model=model: run_model(con, model),  # type: ignore[misc]
                    lambda n: n,
                )
            return fetch(con, spec.models[-1].name)
        finally:
            con.close()

    def _write_rejected(self, pipeline: str, run_id: uuid.UUID, rejected: Any) -> Path:
        directory = self.settings.output_dir / pipeline / str(run_id)
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "rejected.csv"
        rejected.to_csv(path, index=False)
        return path

    # ----------------------------------------------------------------- run
    def run(self, pipeline: LoadedPipeline, *, dry_run: bool = False) -> RunResult:
        spec = pipeline.spec
        started_at = datetime.now(UTC)
        run_id = self.tracker.start(spec.name, spec.mode, pipeline.sha256, dry_run)
        token = run_id_var.set(str(run_id))
        ctx = _Context(run_id)
        logger.info("run_started", extra={"pipeline": spec.name, "dry_run": dry_run})

        stage = "extract"
        extracted = loaded = rejected_count = None
        output: Dataset | None = None
        checks: list[CheckResult] = []
        rejected_path: Path | None = None
        status, error, failed_stage = RunStatus.SUCCEEDED, None, None
        try:
            sources = self._extract(ctx, pipeline)
            extracted = sum(d.rows for d in sources.values())

            stage = "transform"
            transformed = self._transform(ctx, pipeline, sources)

            stage = "quality"
            quality = self._step(
                ctx,
                "quality",
                f"{len(spec.quality)} checks",
                transformed.rows,
                lambda: run_checks(transformed, spec.quality),
                lambda q: q.dataset.rows,
                lambda q: {"rejected_rows": len(q.rejected)} if len(q.rejected) else {},
            )
            checks = quality.results
            output = quality.dataset
            self.tracker.record_checks(run_id, checks)
            rejected_count = len(quality.rejected)
            if rejected_count:
                rejected_path = self._write_rejected(spec.name, run_id, quality.rejected)
            if quality.blocking_checks:
                raise QualityGateError(quality.blocking_checks)

            stage = "load"
            if dry_run:
                loaded = 0
            else:
                final = output
                loaded = self._step(
                    ctx,
                    "load",
                    f"{spec.sink.type} sink",
                    final.rows,
                    lambda: write_sink(
                        final,
                        spec.sink,
                        pipeline.resolve,
                        self.engine,
                        self.settings.warehouse_schema,
                        self.settings.load_chunk_size,
                        run_id.hex[:8],
                    ),
                    lambda n: n,
                )
        except DataFlowError as exc:
            status, error, failed_stage = RunStatus.FAILED, str(exc), stage
            logger.warning("run_failed", extra={"stage": stage, "error": str(exc)[:500]})
        except Exception as exc:
            status, failed_stage = RunStatus.FAILED, stage
            error = f"unexpected {exc.__class__.__name__}: {exc}"
            logger.exception("run_crashed", extra={"stage": stage})

        report_path: Path | None = None
        try:
            report_path = self._report(
                pipeline,
                ctx,
                started_at,
                status,
                extracted,
                loaded,
                rejected_count,
                failed_stage,
                error,
                checks,
                output,
                rejected_path,
                dry_run,
            )
        except OSError:
            # The run outcome matters more than its report; never leave it "running".
            logger.exception("report_write_failed")
        self.tracker.finish(
            run_id,
            status=status,
            rows_extracted=extracted,
            rows_loaded=loaded,
            rows_rejected=rejected_count,
            failed_stage=failed_stage,
            error=error,
            report_path=str(report_path) if report_path else None,
        )
        logger.info("run_finished", extra={"status": status.value, "rows_loaded": loaded})
        run_id_var.reset(token)
        return RunResult(
            run_id=run_id,
            pipeline=spec.name,
            status=status,
            rows_extracted=extracted,
            rows_loaded=loaded,
            rows_rejected=rejected_count,
            failed_stage=failed_stage,
            error=error,
            report_path=report_path,
            rejected_path=rejected_path,
            checks=checks,
        )

    def _report(
        self,
        pipeline: LoadedPipeline,
        ctx: _Context,
        started_at: datetime,
        status: RunStatus,
        extracted: int | None,
        loaded: int | None,
        rejected: int | None,
        failed_stage: str | None,
        error: str | None,
        checks: list[CheckResult],
        output: Dataset | None,
        rejected_path: Path | None,
        dry_run: bool,
    ) -> Path:
        finished_at = datetime.now(UTC)
        report: dict[str, Any] = {
            "run_id": str(ctx.run_id),
            "pipeline": pipeline.spec.name,
            "description": pipeline.spec.description,
            "mode": pipeline.spec.mode,
            "status": status.value,
            "dry_run": dry_run,
            "version": __version__,
            "pipeline_sha256": pipeline.sha256,
            "started_at": started_at.isoformat(timespec="seconds"),
            "finished_at": finished_at.isoformat(timespec="seconds"),
            "duration_ms": int((finished_at - started_at).total_seconds() * 1000),
            "rows": {"extracted": extracted, "rejected": rejected, "loaded": loaded},
            "failed_stage": failed_stage,
            "error": error,
            "steps": ctx.steps,
            "checks": [
                {
                    "name": c.name,
                    "type": c.type,
                    "column": c.column,
                    "severity": c.severity,
                    "passed": c.passed,
                    "failed_rows": c.failed_rows,
                    "action": c.action,
                    "details": c.details,
                }
                for c in checks
            ],
            "profile": profile_frame(output.frame, output.date_columns) if output else [],
            "rejected_path": str(rejected_path) if rejected_path else None,
        }
        directory = self.settings.reports_dir / pipeline.spec.name / str(ctx.run_id)
        return write_report(report, directory)
