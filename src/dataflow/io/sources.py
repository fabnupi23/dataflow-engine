"""Extract: read a source into a Dataset."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable
from pathlib import Path

import duckdb
import pandas as pd
from sqlalchemy import Date, DateTime, Engine, MetaData, Table, select
from sqlalchemy.exc import NoSuchTableError, SQLAlchemyError

from dataflow.core.dataset import Dataset
from dataflow.core.errors import ExtractError
from dataflow.pipeline import spec as s


def _read_csv(path: Path, source: s.CsvSource) -> Dataset:
    # Everything is read as text: types are assigned explicitly by `cast` steps, so
    # identifiers keep their leading zeros and one bad value cannot change a column's type.
    frame = pd.read_csv(
        path, sep=source.delimiter, encoding=source.encoding, dtype="str", keep_default_na=True
    )
    return Dataset(frame)


def _read_json(path: Path, source: s.JsonSource) -> Dataset:
    frame = pd.read_json(path, lines=source.lines, dtype=False)  # keep JSON types as-is
    return Dataset(frame)


def _read_parquet(path: Path) -> Dataset:
    if not path.is_file():
        raise FileNotFoundError(path)
    with duckdb.connect(":memory:") as con:
        relation = con.read_parquet(str(path))
        dates = {
            name
            for name, kind in zip(relation.columns, relation.types, strict=True)
            if str(kind).upper() == "DATE"
        }
        return Dataset(relation.df(), dates)


def _read_postgres(source: s.PostgresSource, engine: Engine, default_schema: str) -> Dataset:
    schema = source.schema_ or default_schema
    try:
        table = Table(source.table, MetaData(), schema=schema, autoload_with=engine)
        with engine.connect() as conn:
            frame = pd.read_sql(select(table), conn)
    except NoSuchTableError as exc:
        raise ExtractError(f"table {schema}.{source.table} does not exist") from exc
    except (SQLAlchemyError, pd.errors.DatabaseError) as exc:
        raise ExtractError(
            f"cannot read {schema}.{source.table}: {exc.__class__.__name__}"
        ) from exc
    dates = {
        c.name
        for c in table.columns
        if isinstance(c.type, Date) and not isinstance(c.type, DateTime)
    }
    for column in dates:
        frame[column] = pd.to_datetime(
            frame[column].map(lambda v: v if isinstance(v, dt.date) else None)
        )
    return Dataset(frame, dates)


def read_source(
    source: s.SourceSpec,
    resolve: Callable[[Path], Path],
    engine: Engine | None,
    default_schema: str,
) -> Dataset:
    """``resolve`` maps a path from the pipeline file to an absolute path."""
    if isinstance(source, s.PostgresSource):
        if engine is None:
            raise ExtractError("a database connection is required for postgres sources")
        return _read_postgres(source, engine, default_schema)
    path = resolve(source.path)
    try:
        if isinstance(source, s.CsvSource):
            return _read_csv(path, source)
        if isinstance(source, s.JsonSource):
            return _read_json(path, source)
        return _read_parquet(path)
    except FileNotFoundError as exc:
        raise ExtractError(f"source file not found: {path}") from exc
    except (ValueError, UnicodeDecodeError, pd.errors.ParserError, duckdb.Error) as exc:
        # EmptyDataError is a ValueError subclass.
        raise ExtractError(f"cannot parse {path.name}: {exc}") from exc
