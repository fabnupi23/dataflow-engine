"""Command-line interface: ``dataflow validate | run | runs | show``."""

from __future__ import annotations

from datetime import UTC
from pathlib import Path
from typing import Annotated

import typer

from dataflow import __version__
from dataflow.core.config import Settings, get_settings
from dataflow.core.db import build_engine
from dataflow.core.errors import PipelineConfigError
from dataflow.core.logging import setup_logging
from dataflow.pipeline.loader import LoadedPipeline, load_pipeline
from dataflow.pipeline.runner import PipelineRunner
from dataflow.tracking.tracker import RunTracker

app = typer.Typer(
    help="DataFlow Engine: declarative ETL/ELT pipelines with data quality checks.",
    no_args_is_help=True,
    add_completion=False,
)

Pipelines = Annotated[list[Path], typer.Argument(help="Pipeline YAML files", show_default=False)]
EXIT_RUN_FAILED = 1
EXIT_CONFIG_ERROR = 2


def _settings() -> Settings:
    settings = get_settings()
    setup_logging(settings.log_level, settings.log_json)
    return settings


def _load_all(paths: list[Path]) -> list[LoadedPipeline]:
    loaded, errors = [], []
    for path in paths:
        try:
            loaded.append(load_pipeline(path))
        except PipelineConfigError as exc:
            errors.append(str(exc))
    if errors:
        for error in errors:
            typer.secho(error, fg="red", err=True)
        raise typer.Exit(EXIT_CONFIG_ERROR)
    return loaded


@app.command()
def version() -> None:
    """Print the version."""
    typer.echo(__version__)


@app.command()
def validate(pipelines: Pipelines) -> None:
    """Check pipeline files without running them."""
    for pipeline in _load_all(pipelines):
        spec = pipeline.spec
        stages = len(spec.steps) if spec.mode == "etl" else len(spec.models)
        typer.echo(
            f"OK  {pipeline.path.name}: {spec.name} ({spec.mode.upper()}, "
            f"{len(spec.source_specs())} source(s), {stages} transform(s), "
            f"{len(spec.quality)} check(s), sink {spec.sink.type})"
        )


@app.command()
def run(
    pipelines: Pipelines,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Run every stage except the load")
    ] = False,
    continue_on_error: Annotated[
        bool,
        typer.Option("--continue-on-error", help="Run the remaining pipelines after a failure"),
    ] = False,
) -> None:
    """Run pipelines in the given order."""
    loaded = _load_all(pipelines)
    settings = _settings()
    engine = build_engine(settings.database_url)
    runner = PipelineRunner(settings, engine)
    failed = False
    try:
        for pipeline in loaded:
            result = runner.run(pipeline, dry_run=dry_run)
            colour = "green" if result.succeeded else "red"
            typer.secho(
                f"{result.status.value.upper():<9} {result.pipeline}  run {result.run_id}\n"
                f"          extracted {result.rows_extracted}, rejected {result.rows_rejected}, "
                f"loaded {result.rows_loaded}",
                fg=colour,
            )
            if result.error:
                typer.secho(f"          {result.failed_stage}: {result.error}", fg="red")
            if result.rejected_path:
                typer.echo(f"          rejected rows: {result.rejected_path}")
            if result.report_path:
                typer.echo(f"          report: {result.report_path}")
            if not result.succeeded:
                failed = True
                if not continue_on_error:
                    break
    finally:
        engine.dispose()
    if failed:
        raise typer.Exit(EXIT_RUN_FAILED)


@app.command()
def runs(
    pipeline: Annotated[str | None, typer.Option(help="Only this pipeline")] = None,
    limit: Annotated[int, typer.Option(min=1, max=500)] = 20,
) -> None:
    """List recent runs."""
    settings = _settings()
    engine = build_engine(settings.database_url)
    try:
        items, total = RunTracker(engine).list_runs(pipeline, limit)
    finally:
        engine.dispose()
    typer.echo(
        f"{'RUN':<10}{'PIPELINE':<24}{'STATUS':<11}{'STARTED (UTC)':<21}"
        f"{'EXTRACTED':>10}{'REJECTED':>10}{'LOADED':>9}{'MS':>8}"
    )
    for r in items:
        typer.echo(
            f"{str(r.id)[:8]:<10}{r.pipeline[:23]:<24}{r.status.value:<11}"
            f"{r.started_at.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S'):<21}"
            f"{_n(r.rows_extracted):>10}{_n(r.rows_rejected):>10}{_n(r.rows_loaded):>9}"
            f"{_n(r.duration_ms):>8}"
        )
    typer.echo(f"{len(items)} of {total} run(s)")


def _n(value: int | None) -> str:
    return "-" if value is None else str(value)


@app.command()
def show(
    run_id: Annotated[str, typer.Argument(help="Run id or a prefix of 6+ characters")],
) -> None:
    """Show a run's steps and quality checks."""
    settings = _settings()
    engine = build_engine(settings.database_url)
    try:
        found = RunTracker(engine).find_run(run_id)
    finally:
        engine.dispose()
    if found is None:
        typer.secho(f"No run matches {run_id!r} (or the prefix is ambiguous)", fg="red", err=True)
        raise typer.Exit(EXIT_RUN_FAILED)
    typer.echo(
        f"Run {found.id}  {found.pipeline}  {found.status.value}"
        f"{'  (dry run)' if found.dry_run else ''}"
    )
    if found.error:
        typer.echo(f"Failed during {found.failed_stage}: {found.error}")
    typer.echo("\nSteps:")
    for step in found.steps:
        mark = "ok  " if step.succeeded else "FAIL"
        typer.echo(
            f"  {step.ordinal:>2}. {mark} {step.stage:<9} {step.name:<28} "
            f"{_n(step.rows_in):>7} -> {_n(step.rows_out):<7} {step.duration_ms:>6} ms"
        )
    if found.checks:
        typer.echo("\nQuality checks:")
        for check in found.checks:
            result = "passed" if check.passed else check.action
            typer.echo(
                f"  {result:<12} {check.severity:<5} {check.name:<36} "
                f"failed rows: {check.failed_rows}"
            )
    if found.report_path:
        typer.echo(f"\nReport: {found.report_path}")


if __name__ == "__main__":  # pragma: no cover
    app()
