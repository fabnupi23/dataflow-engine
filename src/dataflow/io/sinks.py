"""Load: write a Dataset to its destination."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import duckdb
import pandas as pd
from sqlalchemy import Connection, Date, Engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from dataflow.core.dataset import Dataset
from dataflow.core.errors import LoadError
from dataflow.core.identifiers import quote_identifier as q
from dataflow.core.identifiers import validate_identifier
from dataflow.pipeline import spec as s

POSTGRES_MAX_PARAMS = 65_535


def _check_columns(frame: pd.DataFrame) -> None:
    try:
        for column in frame.columns:
            validate_identifier(str(column), "column")
    except ValueError as exc:
        raise LoadError(f"{exc}. Rename it with a 'rename' step before loading.") from exc


def _to_sql(
    frame: pd.DataFrame,
    conn: Connection,
    table: str,
    schema: str,
    if_exists: str,
    dates: set[str],
    chunk_size: int,
) -> None:
    rows_per_batch = max(1, min(chunk_size, (POSTGRES_MAX_PARAMS - 1) // max(1, frame.shape[1])))
    frame.to_sql(
        table,
        conn,
        schema=schema,
        if_exists=if_exists,  # type: ignore[arg-type]
        index=False,
        dtype={c: Date() for c in dates},
        chunksize=rows_per_batch,
        method="multi",
    )


def _upsert(
    frame: pd.DataFrame,
    conn: Connection,
    sink: s.PostgresSink,
    schema: str,
    dates: set[str],
    chunk_size: int,
    run_tag: str,
) -> None:
    key = list(sink.key or [])
    missing = [k for k in key if k not in frame.columns]
    if missing:
        raise LoadError(f"upsert key column(s) {missing} are not in the data")
    if frame.duplicated(subset=key).any():
        raise LoadError(
            f"duplicate values for upsert key {key}; add a drop_duplicates step or a unique check"
        )
    target = f"{q(schema)}.{q(sink.table)}"
    if not inspect(conn).has_table(sink.table, schema=schema):
        _to_sql(frame, conn, sink.table, schema, "fail", dates, chunk_size)
        constraint = q(f"uq_{sink.table}_key"[:63])
        columns = ", ".join(map(q, key))
        conn.execute(text(f"ALTER TABLE {target} ADD CONSTRAINT {constraint} UNIQUE ({columns})"))
        return
    staging = f"_stg_{sink.table}_{run_tag}"[:63]
    _to_sql(frame, conn, staging, schema, "replace", dates, chunk_size)
    columns = ", ".join(q(str(c)) for c in frame.columns)
    updates = [f"{q(str(c))} = EXCLUDED.{q(str(c))}" for c in frame.columns if c not in key]
    action = f"DO UPDATE SET {', '.join(updates)}" if updates else "DO NOTHING"
    conn.execute(
        text(
            f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {q(schema)}.{q(staging)} "
            f"ON CONFLICT ({', '.join(map(q, key))}) {action}"
        )
    )
    conn.execute(text(f"DROP TABLE {q(schema)}.{q(staging)}"))


def _reason(exc: BaseException) -> str:
    """First line of the database's own message: no SQL text and no row values."""
    # pandas wraps SQLAlchemy errors in its own DatabaseError.
    if not isinstance(exc, SQLAlchemyError) and isinstance(exc.__cause__, SQLAlchemyError):
        exc = exc.__cause__
    original = getattr(exc, "orig", None) or exc
    return str(original).strip().splitlines()[0]


def write_postgres(
    data: Dataset,
    sink: s.PostgresSink,
    engine: Engine,
    default_schema: str,
    chunk_size: int,
    run_tag: str,
) -> int:
    frame = data.frame
    _check_columns(frame)
    schema = sink.schema_ or default_schema
    dates = set(data.date_columns)
    try:
        # One transaction: a failed load leaves the target table exactly as it was.
        with engine.begin() as conn:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {q(schema)}"))
            if sink.mode == "upsert":
                _upsert(frame, conn, sink, schema, dates, chunk_size, run_tag)
            else:
                _to_sql(frame, conn, sink.table, schema, sink.mode, dates, chunk_size)
    except (SQLAlchemyError, pd.errors.DatabaseError) as exc:
        raise LoadError(f"loading {schema}.{sink.table} failed: {_reason(exc)}") from exc
    return len(frame)


def _date_projection(dates: set[str]) -> str:
    casts = [f"CAST({q(c)} AS DATE) AS {q(c)}" for c in sorted(dates)]
    return "*" + (f" REPLACE ({', '.join(casts)})" if casts else "")


def write_file(data: Dataset, sink: s.ParquetSink | s.CsvSink, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(sink, s.CsvSink):
        frame = data.frame.copy()
        for column in data.date_columns:
            frame[column] = frame[column].dt.strftime("%Y-%m-%d")
        frame.to_csv(path, index=False)
        return len(frame)
    literal = "'" + str(path).replace("'", "''") + "'"
    with duckdb.connect(":memory:") as con:
        con.register("frame", data.frame)
        try:
            con.execute(
                f"COPY (SELECT {_date_projection(data.date_columns)} FROM frame) "
                f"TO {literal} (FORMAT parquet)"
            )
        except duckdb.Error as exc:
            raise LoadError(f"writing {path.name} failed: {exc}") from exc
    return len(data.frame)


def write_sink(
    data: Dataset,
    sink: s.SinkSpec,
    resolve: Callable[[Path], Path],
    engine: Engine | None,
    default_schema: str,
    chunk_size: int,
    run_tag: str,
) -> int:
    if isinstance(sink, s.PostgresSink):
        if engine is None:
            raise LoadError("a database connection is required for postgres sinks")
        return write_postgres(data, sink, engine, default_schema, chunk_size, run_tag)
    return write_file(data, sink, resolve(sink.path))
