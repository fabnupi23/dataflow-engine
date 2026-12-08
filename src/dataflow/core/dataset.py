"""The unit of data passed between pipeline stages."""

from __future__ import annotations

from dataclasses import dataclass, field

import duckdb
import pandas as pd


@dataclass(slots=True)
class Dataset:
    """A DataFrame plus the logical types pandas cannot express.

    pandas has no date-only dtype that survives a DuckDB round-trip, so columns that
    hold calendar dates are stored as ``datetime64`` and listed in ``date_columns``;
    sinks write them as ``DATE``.
    """

    frame: pd.DataFrame
    date_columns: set[str] = field(default_factory=set)

    @property
    def rows(self) -> int:
        return len(self.frame)

    def with_frame(self, frame: pd.DataFrame) -> Dataset:
        return Dataset(frame, {c for c in self.date_columns if c in frame.columns})


def sandbox() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB that cannot touch the file system or the network.

    Pipeline SQL (filters, derived columns, ELT models) only sees DataFrames that the
    engine registers explicitly. The setting is locked so SQL cannot re-enable access.
    """
    connection = duckdb.connect(":memory:")
    connection.execute("SET enable_external_access = false")
    connection.execute("SET lock_configuration = true")
    return connection
