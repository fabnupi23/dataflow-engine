"""Column profiling for data quality reports."""

from __future__ import annotations

from typing import Any

import pandas as pd

TOP_VALUES = 3


def _scalar(value: Any) -> Any:
    """JSON-friendly representation of a pandas/numpy scalar."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if hasattr(value, "item"):
        return value.item()
    return value


def profile_frame(
    frame: pd.DataFrame, date_columns: set[str] | None = None
) -> list[dict[str, Any]]:
    dates = date_columns or set()
    rows = len(frame)
    profiles: list[dict[str, Any]] = []
    for name in frame.columns:
        series = frame[name]
        nulls = int(series.isna().sum())
        profile: dict[str, Any] = {
            "column": str(name),
            "dtype": "date" if name in dates else str(series.dtype),
            "nulls": nulls,
            "null_pct": round(100 * nulls / rows, 2) if rows else 0.0,
            "distinct": int(series.nunique(dropna=True)),
        }
        present = series.dropna()
        is_numeric = pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(
            series
        )
        if len(present) and (is_numeric or pd.api.types.is_datetime64_any_dtype(series)):
            low, high = present.min(), present.max()
            if name in dates:
                low, high = low.date().isoformat(), high.date().isoformat()
            profile["min"], profile["max"] = _scalar(low), _scalar(high)
            if is_numeric:
                profile["mean"] = round(float(present.mean()), 4)
        elif len(present):
            counts = present.astype("str").value_counts().head(TOP_VALUES)
            profile["top_values"] = [
                {"value": value, "count": int(count)} for value, count in counts.items()
            ]
        profiles.append(profile)
    return profiles
