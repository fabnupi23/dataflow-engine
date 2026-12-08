"""ETL transformation steps, applied in memory with pandas (and DuckDB for SQL expressions)."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

import duckdb
import pandas as pd

from dataflow.core.dataset import Dataset
from dataflow.core.errors import TransformError
from dataflow.core.identifiers import quote_identifier as _quote
from dataflow.pipeline import spec as s

_TRUE = {"true", "t", "yes", "y", "1"}
_FALSE = {"false", "f", "no", "n", "0"}


@dataclass(slots=True)
class StepOutcome:
    dataset: Dataset
    details: dict[str, Any] = field(default_factory=dict)


def _require(frame: pd.DataFrame, columns: Iterable[str], step: str) -> None:
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        available = ", ".join(map(str, frame.columns))
        raise TransformError(f"{step}: unknown column(s) {missing}; available: {available}")


def _is_text(series: pd.Series) -> bool:
    return pd.api.types.is_string_dtype(series) or series.dtype == object


def _run_sql(
    con: duckdb.DuckDBPyConnection, frame: pd.DataFrame, sql: str, step: str
) -> pd.DataFrame:
    con.register("input", frame)
    try:
        return con.execute(sql).df()
    except duckdb.Error as exc:
        raise TransformError(f"{step}: {exc}") from exc
    finally:
        con.unregister("input")


# ------------------------------------------------------------------ casting
def _to_bool(value: object) -> object:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NA
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    return pd.NA


def cast_series(series: pd.Series, target: s.CastType, date_format: str | None) -> pd.Series:
    """Converts a column; values that cannot be converted become null."""
    if target == "int":
        numbers = pd.to_numeric(series, errors="coerce")
        integral = numbers.where(numbers.isna() | (numbers % 1 == 0))
        return integral.astype("Int64")
    if target == "float":
        return pd.to_numeric(series, errors="coerce").astype("float64")
    if target == "str":
        return series.astype("str")
    if target == "bool":
        return series.map(_to_bool).astype("boolean")
    parsed = pd.to_datetime(series, format=date_format or "ISO8601", errors="coerce")
    return parsed.dt.normalize() if target == "date" else parsed


def _cast(data: Dataset, step: s.CastStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    _require(data.frame, step.columns, "cast")
    frame = data.frame.copy()
    coerced: dict[str, int] = {}
    dates = set(data.date_columns)
    for column, target in step.columns.items():
        before = frame[column].notna()
        frame[column] = cast_series(frame[column], target, step.date_format)
        lost = int((before & frame[column].isna()).sum())
        if lost:
            coerced[column] = lost
        if target == "date":
            dates.add(column)
        else:
            dates.discard(column)
    details: dict[str, Any] = {"coerced_to_null": coerced} if coerced else {}
    return StepOutcome(Dataset(frame, dates), details)


# -------------------------------------------------------------- the others
def _rename(data: Dataset, step: s.RenameStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    _require(data.frame, step.columns, "rename")
    frame = data.frame.rename(columns=step.columns)
    dates = {step.columns.get(c, c) for c in data.date_columns}
    return StepOutcome(Dataset(frame, dates))


def _select(data: Dataset, step: s.SelectStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    _require(data.frame, step.columns, "select")
    return StepOutcome(data.with_frame(data.frame[list(step.columns)]))


def _drop_columns(
    data: Dataset, step: s.DropColumnsStep, _: duckdb.DuckDBPyConnection
) -> StepOutcome:
    _require(data.frame, step.columns, "drop_columns")
    return StepOutcome(data.with_frame(data.frame.drop(columns=list(step.columns))))


def _strip(data: Dataset, step: s.StripWhitespaceStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    frame = data.frame.copy()
    if step.columns is None:
        columns = [c for c in frame.columns if _is_text(frame[c])]
    else:
        _require(frame, step.columns, "strip_whitespace")
        columns = list(step.columns)
    blanked = 0
    for column in columns:
        text = frame[column].astype("str").str.strip()
        if step.empty_as_null:
            empty = text == ""
            blanked += int(empty.sum())
            text = text.mask(empty)
        frame[column] = text
    return StepOutcome(data.with_frame(frame), {"blank_to_null": blanked} if blanked else {})


def _normalize_case(
    data: Dataset, step: s.NormalizeCaseStep, _: duckdb.DuckDBPyConnection
) -> StepOutcome:
    _require(data.frame, step.columns, "normalize_case")
    frame = data.frame.copy()
    for column in step.columns:
        text = frame[column].astype("str").str
        frame[column] = getattr(text, step.case)()
    return StepOutcome(data.with_frame(frame))


def _fill_null(data: Dataset, step: s.FillNullStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    _require(data.frame, step.values, "fill_null")
    frame = data.frame.copy()
    filled = {c: int(frame[c].isna().sum()) for c in step.values}
    for column, value in step.values.items():
        frame[column] = frame[column].fillna(value)
    return StepOutcome(data.with_frame(frame), {"filled": {c: n for c, n in filled.items() if n}})


def _drop_null(data: Dataset, step: s.DropNullStep, _: duckdb.DuckDBPyConnection) -> StepOutcome:
    _require(data.frame, step.columns, "drop_null")
    frame = data.frame.dropna(subset=list(step.columns)).reset_index(drop=True)
    return StepOutcome(data.with_frame(frame), {"rows_removed": data.rows - len(frame)})


def _drop_duplicates(
    data: Dataset, step: s.DropDuplicatesStep, _: duckdb.DuckDBPyConnection
) -> StepOutcome:
    subset = list(step.columns) if step.columns else None
    if subset:
        _require(data.frame, subset, "drop_duplicates")
    frame = data.frame.drop_duplicates(subset=subset, keep=step.keep).reset_index(drop=True)
    return StepOutcome(data.with_frame(frame), {"rows_removed": data.rows - len(frame)})


def _replace_values(
    data: Dataset, step: s.ReplaceValuesStep, _: duckdb.DuckDBPyConnection
) -> StepOutcome:
    _require(data.frame, [step.column], "replace_values")
    frame = data.frame.copy()
    column = frame[step.column]
    keys = column.astype("str")
    matches = keys.isin(list(step.mapping)) & column.notna()
    replaced = keys[matches].map(step.mapping)
    frame[step.column] = column.astype(object).where(~matches, replaced)
    if _is_text(column):
        frame[step.column] = frame[step.column].astype("str")
    return StepOutcome(data.with_frame(frame), {"values_replaced": int(matches.sum())})


def _filter(data: Dataset, step: s.FilterStep, con: duckdb.DuckDBPyConnection) -> StepOutcome:
    frame = _run_sql(con, data.frame, f"SELECT * FROM input WHERE {step.condition}", "filter")
    return StepOutcome(data.with_frame(frame), {"rows_removed": data.rows - len(frame)})


def _derive(data: Dataset, step: s.DeriveStep, con: duckdb.DuckDBPyConnection) -> StepOutcome:
    existing = set(data.frame.columns)
    replace = [f"({expr}) AS {_quote(c)}" for c, expr in step.columns.items() if c in existing]
    new = [f"({expr}) AS {_quote(c)}" for c, expr in step.columns.items() if c not in existing]
    projection = "*" + (f" REPLACE ({', '.join(replace)})" if replace else "")
    projection += "".join(f", {item}" for item in new)
    frame = _run_sql(con, data.frame, f"SELECT {projection} FROM input", "derive")
    dates = {c for c in data.date_columns if c not in step.columns}
    return StepOutcome(Dataset(frame, dates))


_HANDLERS: dict[type[Any], Callable[[Dataset, Any, duckdb.DuckDBPyConnection], StepOutcome]] = {
    s.RenameStep: _rename,
    s.SelectStep: _select,
    s.DropColumnsStep: _drop_columns,
    s.StripWhitespaceStep: _strip,
    s.NormalizeCaseStep: _normalize_case,
    s.CastStep: _cast,
    s.FillNullStep: _fill_null,
    s.DropNullStep: _drop_null,
    s.DropDuplicatesStep: _drop_duplicates,
    s.ReplaceValuesStep: _replace_values,
    s.FilterStep: _filter,
    s.DeriveStep: _derive,
}


def apply_step(data: Dataset, step: s.StepSpec, con: duckdb.DuckDBPyConnection) -> StepOutcome:
    return _HANDLERS[type(step)](data, step, con)
