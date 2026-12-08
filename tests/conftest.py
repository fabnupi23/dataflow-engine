"""Shared fixtures. Integration tests use a real PostgreSQL database whose name ends in _test."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from dotenv import dotenv_values
from sqlalchemy import Engine, make_url, text

from dataflow.core.config import Settings
from dataflow.core.db import build_engine

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "data" / "samples"
PIPELINES = ROOT / "pipelines"


def _test_database_url() -> str:
    url = os.environ.get("DATAFLOW_TEST_DATABASE_URL") or dotenv_values(ROOT / ".env").get(
        "DATAFLOW_TEST_DATABASE_URL"
    )
    if not url:
        pytest.skip("DATAFLOW_TEST_DATABASE_URL is not set")
    database = make_url(url).database or ""
    if not database.endswith("_test"):
        raise RuntimeError(
            f"Refusing to run tests against {database!r}: the test database name must end in _test"
        )
    return url


@pytest.fixture(scope="session")
def database_url() -> str:
    return _test_database_url()


@pytest.fixture(scope="session")
def engine(database_url: str) -> Iterator[Engine]:
    config = Config(str(ROOT / "alembic.ini"))
    config.attributes["database_url"] = database_url
    config.attributes["configure_logger"] = False
    command.downgrade(config, "base")
    command.upgrade(config, "head")
    engine = build_engine(database_url)
    yield engine
    engine.dispose()


@pytest.fixture
def settings(tmp_path: Path, database_url: str) -> Settings:
    return Settings(
        _env_file=None,
        environment="test",
        database_url=database_url,
        output_dir=tmp_path / "output",
        reports_dir=tmp_path / "reports",
        log_json=False,
    )


@pytest.fixture
def db(engine: Engine) -> Engine:
    """A clean database: no tracked runs and no warehouse tables."""
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE dataflow.pipeline_runs CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS warehouse CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS other CASCADE"))
    return engine
