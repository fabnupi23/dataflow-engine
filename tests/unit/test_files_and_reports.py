import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from dataflow.core.dataset import Dataset
from dataflow.core.errors import ExtractError, LoadError
from dataflow.io.sinks import _check_columns, write_file, write_sink
from dataflow.io.sources import read_source
from dataflow.pipeline import spec as s
from dataflow.reporting.profile import profile_frame
from dataflow.reporting.report import write_report
from tests.conftest import SAMPLES


def identity(path: Path) -> Path:
    return path


def read(source: s.SourceSpec, engine: Any = None) -> Dataset:
    return read_source(source, identity, engine, "warehouse")


class TestSources:
    def test_csv_is_read_as_text(self, tmp_path):
        path = tmp_path / "x.csv"
        path.write_text("id;amount\n007;1.50\n008;\n", encoding="utf-8")
        data = read(s.CsvSource(type="csv", path=path, delimiter=";"))
        assert data.frame["id"].tolist() == ["007", "008"]
        assert data.frame["amount"].isna().tolist() == [False, True]

    def test_json_lines_sample(self):
        data = read(s.JsonSource(type="json", path=SAMPLES / "customers.jsonl"))
        assert data.rows == 310
        assert "email" in data.frame.columns

    def test_parquet_round_trip_keeps_dates(self, tmp_path):
        frame = pd.DataFrame({"day": pd.to_datetime(["2026-01-01"]), "v": [1]})
        path = tmp_path / "out" / "x.parquet"
        assert (
            write_file(Dataset(frame, {"day"}), s.ParquetSink(type="parquet", path=path), path) == 1
        )
        back = read(s.ParquetSource(type="parquet", path=path))
        assert back.date_columns == {"day"}
        assert back.frame["v"].tolist() == [1]

    @pytest.mark.parametrize(
        ("source", "message"),
        [
            (s.CsvSource(type="csv", path=Path("missing.csv")), "source file not found"),
            (
                s.ParquetSource(type="parquet", path=Path("missing.parquet")),
                "source file not found",
            ),
        ],
    )
    def test_missing_files(self, tmp_path, source, message):
        with pytest.raises(ExtractError, match=message):
            read_source(source, lambda p: tmp_path / p, None, "warehouse")

    def test_unparseable_files(self, tmp_path):
        bad_json = tmp_path / "bad.jsonl"
        bad_json.write_text("{not json\n", encoding="utf-8")
        with pytest.raises(ExtractError, match=r"cannot parse bad\.jsonl"):
            read(s.JsonSource(type="json", path=bad_json))
        bad_parquet = tmp_path / "bad.parquet"
        bad_parquet.write_bytes(b"not parquet")
        with pytest.raises(ExtractError, match=r"cannot parse bad\.parquet"):
            read(s.ParquetSource(type="parquet", path=bad_parquet))
        empty = tmp_path / "empty.csv"
        empty.write_bytes(b"")
        with pytest.raises(ExtractError, match=r"cannot parse empty\.csv"):
            read(s.CsvSource(type="csv", path=empty))

    def test_postgres_source_needs_an_engine(self):
        with pytest.raises(ExtractError, match="database connection is required"):
            read(s.PostgresSource(type="postgres", table="t"))


class TestFileSinks:
    def test_csv_writes_dates_as_iso(self, tmp_path):
        frame = pd.DataFrame({"day": pd.to_datetime(["2026-03-01"]), "v": [2]})
        path = tmp_path / "nested" / "x.csv"
        rows = write_sink(
            Dataset(frame, {"day"}), s.CsvSink(type="csv", path=path), identity, None, "w", 10, "t"
        )
        assert rows == 1
        assert path.read_text(encoding="utf-8").splitlines() == ["day,v", "2026-03-01,2"]

    def test_parquet_write_errors(self, tmp_path):
        path = tmp_path / "x.parquet"
        path.mkdir()  # a directory where the file should go
        with pytest.raises(LoadError, match=r"writing x\.parquet failed"):
            write_file(
                Dataset(pd.DataFrame({"v": [1]})), s.ParquetSink(type="parquet", path=path), path
            )

    def test_postgres_sink_needs_an_engine(self):
        sink = s.PostgresSink(type="postgres", table="t")
        with pytest.raises(LoadError, match="database connection is required"):
            write_sink(Dataset(pd.DataFrame({"v": [1]})), sink, identity, None, "w", 10, "t")

    def test_column_names_must_be_identifiers(self):
        with pytest.raises(LoadError, match="Rename it with a 'rename' step"):
            _check_columns(pd.DataFrame({"Order ID": [1]}))


class TestProfile:
    def test_numeric_date_text_and_empty_columns(self):
        frame = pd.DataFrame(
            {
                "n": [1, 2, None, 4],
                "d": pd.to_datetime(pd.Series(["2026-01-02", None, "2026-01-01", "2026-01-05"])),
                "t": pd.Series(["a", "b", "a", None], dtype="str"),
                "flag": pd.array([True, False, None, True], dtype="boolean"),
                "empty": [None] * 4,
            }
        )
        profile = {p["column"]: p for p in profile_frame(frame, {"d"})}
        assert profile["n"] == {
            "column": "n",
            "dtype": "float64",
            "nulls": 1,
            "null_pct": 25.0,
            "distinct": 3,
            "min": 1.0,
            "max": 4.0,
            "mean": 2.3333,
        }
        assert (profile["d"]["dtype"], profile["d"]["min"], profile["d"]["max"]) == (
            "date",
            "2026-01-01",
            "2026-01-05",
        )
        assert profile["t"]["top_values"] == [
            {"value": "a", "count": 2},
            {"value": "b", "count": 1},
        ]
        assert "mean" not in profile["flag"]
        assert profile["empty"]["null_pct"] == 100.0

    def test_datetime_bounds_are_iso_strings(self):
        profile = profile_frame(pd.DataFrame({"ts": pd.to_datetime(["2026-01-01 10:00"])}))[0]
        assert profile["min"] == "2026-01-01T10:00:00"

    def test_empty_frame(self):
        assert profile_frame(pd.DataFrame({"a": []}))[0]["null_pct"] == 0.0


def test_report_is_written_as_json_and_escaped_html(tmp_path):
    report = {
        "run_id": "0" * 32,
        "pipeline": "demo",
        "description": "<script>alert(1)</script>",
        "mode": "etl",
        "status": "failed",
        "dry_run": True,
        "version": "1.0.0",
        "started_at": "2026-01-01T00:00:00",
        "duration_ms": 5,
        "rows": {"extracted": 3, "rejected": None, "loaded": None},
        "failed_stage": "quality",
        "error": "Data quality checks failed: x",
        "steps": [
            {
                "ordinal": 1,
                "stage": "extract",
                "name": "source (csv)",
                "succeeded": False,
                "rows_in": None,
                "rows_out": None,
                "duration_ms": 1,
                "details": {"k": "<b>"},
                "error": "boom",
            }
        ],
        "checks": [
            {
                "name": "x",
                "severity": "error",
                "passed": False,
                "action": "failed",
                "failed_rows": 1,
                "details": {"examples": ["<img src=x onerror=alert(1)>"]},
            }
        ],
        "profile": [
            {
                "column": "c",
                "dtype": "str",
                "nulls": 0,
                "null_pct": 0,
                "distinct": 1,
                "top_values": [{"value": "v", "count": 1}],
            }
        ],
        "rejected_path": "output/rejected.csv",
    }
    path = write_report(report, tmp_path / "r")
    html = path.read_text(encoding="utf-8")
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;" in html
    assert "<img src=x" not in html
    assert (
        json.loads((tmp_path / "r" / "report.json").read_text(encoding="utf-8"))["pipeline"]
        == "demo"
    )
