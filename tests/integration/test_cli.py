from datetime import UTC, datetime, timedelta

import pytest
from typer.testing import CliRunner

from dataflow import __version__
from dataflow.cli import EXIT_CONFIG_ERROR, EXIT_RUN_FAILED, app
from dataflow.core.config import get_settings
from tests.conftest import PIPELINES

cli = CliRunner()
CUSTOMERS = str(PIPELINES / "customers_etl.yml")
ORDERS = str(PIPELINES / "orders_etl.yml")


@pytest.fixture(autouse=True)
def environment(monkeypatch, tmp_path, database_url, db):
    monkeypatch.setenv("DATAFLOW_DATABASE_URL", database_url)
    monkeypatch.setenv("DATAFLOW_OUTPUT_DIR", str(tmp_path / "output"))
    monkeypatch.setenv("DATAFLOW_REPORTS_DIR", str(tmp_path / "reports"))
    monkeypatch.setenv("DATAFLOW_LOG_LEVEL", "WARNING")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def broken(tmp_path):
    path = tmp_path / "broken.yml"
    path.write_text(
        "name: broken\nsource: {type: csv, path: missing.csv}\nsink: {type: csv, path: o.csv}\n",
        encoding="utf-8",
    )
    return str(path)


def test_version():
    assert cli.invoke(app, ["version"]).output.strip() == __version__


def test_validate():
    result = cli.invoke(app, ["validate", CUSTOMERS, ORDERS])
    assert result.exit_code == 0
    assert (
        "OK  customers_etl.yml: customers (ETL, 1 source(s), 6 transform(s), 7 check(s)"
        in result.output
    )


def test_validate_reports_every_invalid_file(tmp_path):
    bad = tmp_path / "bad.yml"
    bad.write_text("name: x\n", encoding="utf-8")
    result = cli.invoke(app, ["validate", str(bad), str(tmp_path / "missing.yml")])
    assert result.exit_code == EXIT_CONFIG_ERROR
    assert "bad.yml: invalid pipeline" in result.output
    assert "Cannot read pipeline file" in result.output


def test_run_runs_and_show():
    result = cli.invoke(app, ["run", CUSTOMERS, "--dry-run"])
    assert result.exit_code == 0, result.output
    assert "SUCCEEDED customers" in result.output
    assert "extracted 310, rejected 12, loaded 0" in result.output
    assert "rejected rows:" in result.output

    listing = cli.invoke(app, ["runs", "--pipeline", "customers"])
    assert listing.exit_code == 0
    assert "1 of 1 run(s)" in listing.output
    run_id = listing.output.splitlines()[1].split()[0]
    started = " ".join(listing.output.splitlines()[1].split()[3:5])
    shown_utc = datetime.strptime(started, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    assert abs(datetime.now(UTC) - shown_utc) < timedelta(minutes=5)  # UTC, not the DB session zone

    shown = cli.invoke(app, ["show", run_id])
    assert shown.exit_code == 0
    assert "(dry run)" in shown.output
    assert "quarantined  error regex:email" in shown.output
    assert "Report:" in shown.output


def test_failed_run_stops_unless_continue_on_error(broken):
    stopped = cli.invoke(app, ["run", broken, CUSTOMERS, "--dry-run"])
    assert stopped.exit_code == EXIT_RUN_FAILED
    assert "FAILED    broken" in stopped.output
    assert "extract: source file not found" in stopped.output
    assert "customers" not in stopped.output

    continued = cli.invoke(app, ["run", broken, CUSTOMERS, "--dry-run", "--continue-on-error"])
    assert continued.exit_code == EXIT_RUN_FAILED
    assert "SUCCEEDED customers" in continued.output

    failed_id = cli.invoke(app, ["runs", "--pipeline", "broken"]).output.splitlines()[1].split()[0]
    shown = cli.invoke(app, ["show", failed_id])
    assert "Failed during extract" in shown.output
    assert "FAIL extract" in shown.output


def test_show_unknown_run():
    result = cli.invoke(app, ["show", "deadbeef"])
    assert result.exit_code == EXIT_RUN_FAILED
    assert "No run matches" in result.output
