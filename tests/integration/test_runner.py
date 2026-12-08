"""End-to-end runs against PostgreSQL, using the bundled sample data and pipelines."""

import json
import logging
import uuid
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, text

from dataflow.core.logging import JsonFormatter
from dataflow.pipeline.loader import LoadedPipeline, load_pipeline
from dataflow.pipeline.runner import PipelineRunner
from dataflow.tracking.models import PipelineRun, RunStatus
from dataflow.tracking.tracker import RunTracker
from tests.conftest import PIPELINES, SAMPLES


def stored(db: Engine, run_id: uuid.UUID) -> PipelineRun:
    run = RunTracker(db).get_run(run_id)
    assert run is not None
    return run


@pytest.fixture
def runner(settings, db):
    return PipelineRunner(settings, db)


def scalar(db: Engine, sql: str) -> Any:
    with db.connect() as conn:
        return conn.execute(text(sql)).scalar()


def write_pipeline(tmp_path: Path, body: str, name: str = "p.yml") -> LoadedPipeline:
    path = tmp_path / name
    path.write_text(body.replace("SAMPLES", SAMPLES.as_posix()), encoding="utf-8")
    return load_pipeline(path)


def test_sample_pipelines_end_to_end(runner, db):
    customers = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"))
    orders = runner.run(load_pipeline(PIPELINES / "orders_etl.yml"))
    sales = runner.run(load_pipeline(PIPELINES / "daily_sales_elt.yml"))

    assert [r.status for r in (customers, orders, sales)] == [RunStatus.SUCCEEDED] * 3
    assert (customers.rows_extracted, customers.rows_rejected, customers.rows_loaded) == (
        310,
        12,
        288,
    )
    assert (orders.rows_extracted, orders.rows_rejected, orders.rows_loaded) == (2040, 85, 1915)
    assert sales.rows_loaded == scalar(db, "SELECT count(*) FROM warehouse.daily_sales")

    # The mart reconciles with its source table.
    assert scalar(
        db, "SELECT round(sum(revenue)::numeric, 2) FROM warehouse.daily_sales"
    ) == scalar(
        db, "SELECT round(sum(total)::numeric, 2) FROM warehouse.orders WHERE status = 'completed'"
    )
    # Cleaning worked: no duplicates, no invalid statuses, ISO country codes only.
    assert scalar(db, "SELECT count(*) - count(DISTINCT order_id) FROM warehouse.orders") == 0
    assert scalar(db, "SELECT count(*) FROM warehouse.orders WHERE quantity < 1") == 0
    assert (
        scalar(
            db, "SELECT count(DISTINCT country) FROM warehouse.customers WHERE length(country) <> 2"
        )
        == 0
    )

    # Quarantined rows are kept with the reason they were rejected.
    rejected = orders.rejected_path.read_text(encoding="utf-8").splitlines()
    assert len(rejected) == 1 + 85
    assert rejected[0].endswith("_rejected_by")

    # Reports and tracking.
    report = json.loads((orders.report_path.parent / "report.json").read_text(encoding="utf-8"))
    assert report["rows"] == {"extracted": 2040, "rejected": 85, "loaded": 1915}
    assert {c["action"] for c in report["checks"]} == {"quarantined", "none"}
    assert any(p["column"] == "order_date" and p["dtype"] == "date" for p in report["profile"])
    run = stored(db, orders.run_id)
    assert run.status is RunStatus.SUCCEEDED
    assert [s.stage for s in run.steps] == ["extract"] + ["transform"] * 6 + ["quality", "load"]
    assert len(run.checks) == 9
    assert run.duration_ms is not None


def test_upsert_makes_reruns_idempotent(runner, db):
    pipeline = load_pipeline(PIPELINES / "orders_etl.yml")
    runner.run(pipeline)
    second = runner.run(pipeline)
    assert second.succeeded
    assert scalar(db, "SELECT count(*) FROM warehouse.orders") == 1915


def test_dry_run_loads_nothing(runner, db):
    result = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"), dry_run=True)
    assert result.succeeded
    assert result.rows_loaded == 0
    assert scalar(db, "SELECT to_regclass('warehouse.customers') IS NULL")
    assert stored(db, result.run_id).dry_run


def test_quality_gate_failure_blocks_the_load(runner, db, tmp_path):
    pipeline = write_pipeline(
        tmp_path,
        """
name: strict_orders
source: {type: csv, path: SAMPLES/orders.csv}
steps:
  - {op: cast, columns: {quantity: int}}
quality:
  - {type: unique, columns: [order_id]}
  - {type: range, column: quantity, min: 1, severity: warn}
sink: {type: postgres, table: strict_orders}
""",
    )
    result = runner.run(pipeline)
    assert result.status is RunStatus.FAILED
    assert result.failed_stage == "quality"
    assert "unique:order_id" in result.error
    assert result.rows_loaded is None
    assert scalar(db, "SELECT to_regclass('warehouse.strict_orders') IS NULL")
    run = stored(db, result.run_id)
    assert {c.name: c.action for c in run.checks} == {
        "unique:order_id": "failed",
        "range:quantity": "warned",
    }
    assert result.report_path.exists()


def test_extract_failure_is_tracked(runner, db, tmp_path):
    pipeline = write_pipeline(
        tmp_path,
        """
name: broken
source: {type: csv, path: does-not-exist.csv}
sink: {type: csv, path: out.csv}
""",
    )
    result = runner.run(pipeline)
    assert (result.status, result.failed_stage) == (RunStatus.FAILED, "extract")
    run = stored(db, result.run_id)
    assert run.steps[0].succeeded is False
    assert "source file not found" in (run.steps[0].error or "")
    assert "No output data" in result.report_path.read_text(encoding="utf-8")


def test_transform_failure_names_the_step(runner, tmp_path):
    pipeline = write_pipeline(
        tmp_path,
        """
name: bad_sql
source: {type: csv, path: SAMPLES/orders.csv}
steps:
  - {op: filter, condition: "no_such_column > 1"}
sink: {type: csv, path: out.csv}
""",
    )
    result = runner.run(pipeline)
    assert (result.status, result.failed_stage) == (RunStatus.FAILED, "transform")
    assert result.error.startswith("filter:")


def test_elt_to_parquet(runner, tmp_path):
    pipeline = write_pipeline(
        tmp_path,
        """
name: sku_summary
mode: elt
sources:
  orders: {type: csv, path: SAMPLES/orders.csv}
models:
  - name: summary
    sql: SELECT sku, count(*) AS order_lines FROM orders GROUP BY sku ORDER BY sku
quality:
  - {type: row_count, min: 8, max: 8}
sink: {type: parquet, path: out/summary.parquet}
""",
    )
    result = runner.run(pipeline)
    assert result.succeeded, result.error
    assert result.rows_loaded == 8
    assert (tmp_path / "out" / "summary.parquet").stat().st_size > 0


def test_unexpected_errors_are_recorded(runner, db, monkeypatch):
    def explode(*_args, **_kwargs):
        raise RuntimeError("disk on fire")

    monkeypatch.setattr("dataflow.pipeline.runner.write_sink", explode)
    result = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"))
    assert (result.status, result.failed_stage) == (RunStatus.FAILED, "load")
    assert result.error == "unexpected RuntimeError: disk on fire"
    assert stored(db, result.run_id).status is RunStatus.FAILED


def test_report_failure_still_closes_the_run(runner, db, monkeypatch):
    def no_disk(*_args, **_kwargs):
        raise OSError("read-only file system")

    monkeypatch.setattr("dataflow.pipeline.runner.write_report", no_disk)
    result = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"), dry_run=True)
    assert result.succeeded
    assert result.report_path is None
    assert stored(db, result.run_id).status is RunStatus.SUCCEEDED


class TestTrackerQueries:
    def test_list_and_find_runs(self, runner, db):
        first = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"), dry_run=True)
        runner.run(load_pipeline(PIPELINES / "orders_etl.yml"), dry_run=True)
        tracker = RunTracker(db)

        runs, total = tracker.list_runs()
        assert total == 2
        assert [r.pipeline for r in runs] == ["orders", "customers"]
        only, total = tracker.list_runs(pipeline="customers", limit=1)
        assert (total, only[0].id) == (1, first.run_id)

        full = tracker.find_run(str(first.run_id))
        prefix = tracker.find_run(str(first.run_id)[:8].upper())
        assert full is not None
        assert full.id == first.run_id
        assert prefix is not None
        assert prefix.id == first.run_id
        assert tracker.find_run("abc") is None  # too short
        assert tracker.find_run("zzzzzzzz") is None  # not hex
        assert tracker.find_run(str(uuid.uuid4())) is None


def test_runs_with_verbose_structured_logging(runner):
    """Every log call must build a valid record (reserved LogRecord keys would raise)."""
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(self.format(record))

    handler = Capture()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    previous = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    try:
        result = runner.run(load_pipeline(PIPELINES / "customers_etl.yml"), dry_run=True)
    finally:
        root.removeHandler(handler)
        root.setLevel(previous)
    assert result.succeeded, result.error
    records = [json.loads(line) for line in lines]
    steps = [r for r in records if r["message"] == "step_finished"]
    assert [r["step"] for r in steps][:2] == ["source (json)", "strip_whitespace"]
    assert {r["run_id"] for r in steps} == {str(result.run_id)}
