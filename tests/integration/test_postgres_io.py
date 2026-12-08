import pandas as pd
import pytest
from sqlalchemy import text

from dataflow.core.dataset import Dataset
from dataflow.core.errors import ExtractError, LoadError
from dataflow.io.sinks import write_postgres
from dataflow.io.sources import read_source
from dataflow.pipeline import spec as s


def sink(**kwargs):
    return s.PostgresSink(type="postgres", **{"table": "items", **kwargs})


def load(db, frame, dates=(), chunk_size=1000, **kwargs):
    return write_postgres(
        Dataset(frame, set(dates)), sink(**kwargs), db, "warehouse", chunk_size, "abcd1234"
    )


def rows(db, sql):
    with db.connect() as conn:
        return [tuple(r) for r in conn.execute(text(sql))]


FRAME = pd.DataFrame(
    {"id": [1, 2], "name": ["a", "b"], "day": pd.to_datetime(["2026-01-01", "2026-01-02"])}
)


def test_replace_creates_schema_table_and_date_column(db):
    assert load(db, FRAME, dates=["day"]) == 2
    assert load(db, FRAME.head(1), dates=["day"]) == 1
    assert rows(db, "SELECT id, name, day::text FROM warehouse.items") == [(1, "a", "2026-01-01")]
    kinds = rows(
        db,
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema='warehouse' AND table_name='items' AND column_name='day'",
    )
    assert kinds == [("date",)]


def test_append_adds_rows_in_batches(db):
    load(db, FRAME, mode="append")
    load(db, FRAME, mode="append", chunk_size=1)
    assert rows(db, "SELECT count(*) FROM warehouse.items") == [(4,)]


def test_upsert_creates_a_unique_key_then_merges(db):
    load(db, FRAME, mode="upsert", key=["id"])
    changed = pd.DataFrame(
        {"id": [2, 3], "name": ["B", "c"], "day": pd.to_datetime(["2026-02-02", "2026-03-03"])}
    )
    load(db, changed, dates=["day"], mode="upsert", key=["id"])
    assert rows(db, "SELECT id, name FROM warehouse.items ORDER BY id") == [
        (1, "a"),
        (2, "B"),
        (3, "c"),
    ]
    # The staging table is cleaned up.
    assert rows(
        db, "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '\\_stg%'"
    ) == [(0,)]


def test_upsert_with_only_key_columns_ignores_existing_rows(db):
    keys = pd.DataFrame({"id": [1, 2]})
    load(db, keys, mode="upsert", key=["id"])
    load(db, pd.DataFrame({"id": [2, 3]}), mode="upsert", key=["id"])
    assert rows(db, "SELECT id FROM warehouse.items ORDER BY id") == [(1,), (2,), (3,)]


@pytest.mark.parametrize(
    ("frame", "message"),
    [
        (pd.DataFrame({"id": [1, 1]}), "duplicate values for upsert key"),
        (pd.DataFrame({"other": [1]}), r"upsert key column\(s\) \['id'\]"),
    ],
)
def test_upsert_rejects_bad_batches(db, frame, message):
    with pytest.raises(LoadError, match=message):
        load(db, frame, mode="upsert", key=["id"])


def test_upsert_into_a_table_without_unique_key_fails_cleanly(db):
    load(db, FRAME, mode="replace")
    with pytest.raises(LoadError, match=r"loading warehouse\.items failed"):
        load(db, FRAME, mode="upsert", key=["id"])


def test_failed_load_leaves_the_table_unchanged(db):
    load(db, FRAME)
    incompatible = pd.DataFrame(
        {"id": ["not a number"], "name": ["x"], "day": FRAME["day"].head(1)}
    )
    with pytest.raises(LoadError, match=r"loading warehouse\.items failed") as info:
        load(db, incompatible, mode="append")
    assert "not a number" not in str(info.value)  # row values never reach the message
    assert rows(db, "SELECT count(*) FROM warehouse.items") == [(2,)]


def test_explicit_schema_overrides_the_default(db):
    write_postgres(Dataset(FRAME), sink(schema="other"), db, "warehouse", 100, "t")
    assert rows(db, "SELECT count(*) FROM other.items") == [(2,)]


def test_postgres_source_reads_dates_back(db):
    load(db, FRAME, dates=["day"])
    data = read_source(
        s.PostgresSource(type="postgres", table="items"), lambda p: p, db, "warehouse"
    )
    assert data.date_columns == {"day"}
    assert data.frame["day"].tolist() == FRAME["day"].tolist()


def test_postgres_source_missing_table(db):
    with pytest.raises(ExtractError, match=r"warehouse\.nope does not exist"):
        read_source(s.PostgresSource(type="postgres", table="nope"), lambda p: p, db, "warehouse")
