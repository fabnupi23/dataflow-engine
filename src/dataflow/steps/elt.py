"""ELT: raw sources are loaded into DuckDB tables, then SQL models are materialised in order."""

from __future__ import annotations

from collections.abc import Mapping

import duckdb

from dataflow.core.dataset import Dataset
from dataflow.core.errors import TransformError
from dataflow.core.identifiers import quote_identifier as _quote
from dataflow.pipeline.spec import SqlModel


def load_raw(con: duckdb.DuckDBPyConnection, sources: Mapping[str, Dataset]) -> None:
    """Materialises every source as a DuckDB table named after it (date columns as DATE)."""
    for name, data in sources.items():
        view = f"__raw_{name}"
        con.register(view, data.frame)
        casts = [f"CAST({_quote(c)} AS DATE) AS {_quote(c)}" for c in sorted(data.date_columns)]
        projection = "*" + (f" REPLACE ({', '.join(casts)})" if casts else "")
        con.execute(f"CREATE OR REPLACE TABLE {_quote(name)} AS SELECT {projection} FROM {view}")
        con.unregister(view)


def run_model(con: duckdb.DuckDBPyConnection, model: SqlModel) -> int:
    """Creates (or replaces) the model's table and returns its row count."""
    sql = model.sql.strip().rstrip(";")
    try:
        con.execute(f"CREATE OR REPLACE TABLE {_quote(model.name)} AS {sql}")
        row = con.execute(f"SELECT count(*) FROM {_quote(model.name)}").fetchone()
    except duckdb.Error as exc:
        raise TransformError(f"model {model.name!r}: {exc}") from exc
    return int(row[0]) if row else 0


def fetch(con: duckdb.DuckDBPyConnection, table: str) -> Dataset:
    """Reads a DuckDB table back into pandas, remembering which columns are DATE."""
    frame = con.execute(f"SELECT * FROM {_quote(table)}").df()
    described = con.execute(f"DESCRIBE {_quote(table)}").fetchall()
    dates = {str(row[0]) for row in described if str(row[1]).upper() == "DATE"}
    return Dataset(frame, dates)
