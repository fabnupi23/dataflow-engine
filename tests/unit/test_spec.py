from pathlib import Path
from typing import Any, ClassVar

import pytest

from dataflow.core.config import Settings
from dataflow.core.errors import PipelineConfigError, QualityGateError
from dataflow.core.identifiers import quote_identifier, validate_identifier
from dataflow.pipeline.loader import MAX_PIPELINE_FILE_BYTES, load_pipeline, parse_pipeline
from dataflow.pipeline.spec import CsvSource, PostgresSink
from tests.conftest import PIPELINES

ETL = """
name: demo
source: {type: csv, path: data.csv}
steps:
  - {op: rename, columns: {"Order ID": order_id}}
  - {op: cast, columns: {order_id: int}}
quality:
  - {type: not_null, column: order_id}
sink: {type: parquet, path: out/demo.parquet}
"""


def test_parses_etl_pipeline():
    spec = parse_pipeline(ETL)
    assert spec.mode == "etl"
    assert isinstance(spec.source, CsvSource)
    assert [step.op for step in spec.steps] == ["rename", "cast"]
    assert list(spec.source_specs()) == ["source"]


def test_bundled_pipelines_are_valid():
    names = {load_pipeline(path).spec.name for path in PIPELINES.glob("*.yml")}
    assert names == {"customers", "orders", "daily_sales"}


def test_sink_accepts_schema_alias():
    spec = parse_pipeline(
        ETL.replace(
            "{type: parquet, path: out/demo.parquet}", "{type: postgres, table: t, schema: s}"
        )
    )
    assert isinstance(spec.sink, PostgresSink)
    assert spec.sink.schema_ == "s"


@pytest.mark.parametrize(
    ("yaml_text", "message"),
    [
        ("name: x\nsink: {type: csv, path: o.csv}", "exactly one 'source'"),
        ("[1, 2]", "must be a YAML mapping"),
        ("name: [unclosed", "invalid YAML"),
        (ETL.replace("name: demo", "name: 1bad"), "not a valid identifier"),
        (ETL.replace("op: cast", "op: explode"), "steps.1"),
        (ETL + "unknown_key: 1\n", "unknown_key"),
        (
            ETL.replace(
                "type: parquet, path: out/demo.parquet", "type: postgres, table: t, mode: upsert"
            ),
            "upsert mode requires a key",
        ),
        (
            ETL.replace("{type: not_null, column: order_id}", "{type: range, column: order_id}"),
            "needs min, max or both",
        ),
        (
            ETL.replace(
                "{type: not_null, column: order_id}", "{type: range, column: a, min: 5, max: 1}"
            ),
            "must not exceed max",
        ),
        (ETL.replace("{type: not_null, column: order_id}", "{type: row_count}"), "needs min, max"),
        (
            ETL.replace(
                "{type: not_null, column: order_id}", "{type: regex, column: a, pattern: '('}"
            ),
            "invalid regular expression",
        ),
        (
            ETL.replace(
                "{type: not_null, column: order_id}",
                "{type: not_null, column: a, name: x}\n  - {type: not_null, column: b, name: x}",
            ),
            "duplicate check names",
        ),
        (ETL + "models: [{name: m, sql: select 1}]\n", "only allowed in ELT"),
    ],
)
def test_rejects_invalid_pipelines(yaml_text, message):
    with pytest.raises(PipelineConfigError, match=message):
        parse_pipeline(yaml_text)


ELT = """
name: mart
mode: elt
sources:
  a: {type: csv, path: a.csv}
models:
  - {name: m1, sql: "SELECT * FROM a"}
sink: {type: csv, path: out.csv}
"""


def test_parses_elt_pipeline():
    spec = parse_pipeline(ELT)
    assert list(spec.source_specs()) == ["a"]
    assert spec.models[0].name == "m1"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (
            lambda t: t.replace('models:\n  - {name: m1, sql: "SELECT * FROM a"}\n', ""),
            "at least one SQL model",
        ),
        (lambda t: t.replace("{name: m1,", "{name: a,"), "duplicate model/source names"),
        (lambda t: t + "steps: [{op: drop_null, columns: [x]}]\n", "only allowed in ETL"),
        (lambda t: t + "source: {type: csv, path: b.csv}\n", "need 'sources'"),
    ],
)
def test_rejects_invalid_elt(change, message):
    with pytest.raises(PipelineConfigError, match=message):
        parse_pipeline(change(ELT))


class TestLoader:
    def test_resolves_paths_relative_to_the_pipeline_file(self, tmp_path):
        path = tmp_path / "p.yml"
        path.write_text(ETL, encoding="utf-8")
        loaded = load_pipeline(path)
        assert loaded.resolve(Path("data.csv")) == (tmp_path / "data.csv").resolve()
        assert loaded.resolve(tmp_path / "abs.csv") == tmp_path / "abs.csv"
        assert len(loaded.sha256) == 64

    def test_missing_file(self, tmp_path):
        with pytest.raises(PipelineConfigError, match="Cannot read pipeline file"):
            load_pipeline(tmp_path / "nope.yml")

    def test_too_large(self, tmp_path):
        path = tmp_path / "big.yml"
        path.write_bytes(b"#" * (MAX_PIPELINE_FILE_BYTES + 1))
        with pytest.raises(PipelineConfigError, match="larger than 1 MB"):
            load_pipeline(path)

    def test_not_utf8(self, tmp_path):
        path = tmp_path / "latin.yml"
        path.write_bytes("name: caf\xe9".encode("latin-1"))
        with pytest.raises(PipelineConfigError, match="UTF-8"):
            load_pipeline(path)

    def test_errors_name_the_offending_field(self):
        with pytest.raises(PipelineConfigError) as info:
            parse_pipeline(
                ETL.replace(
                    "{op: cast, columns: {order_id: int}}", "{op: cast, columns: {order_id: money}}"
                ),
                "p.yml",
            )
        assert str(info.value).startswith("p.yml: invalid pipeline")
        assert "steps.1.cast.columns.order_id" in str(info.value)


class TestIdentifiers:
    @pytest.mark.parametrize("name", ["orders", "_tmp", "Daily_Sales_2026", "a" * 63])
    def test_valid(self, name):
        assert validate_identifier(name) == name

    @pytest.mark.parametrize("name", ["", "1st", "drop table", "a;b", 'x"y', "a" * 64, "naïve"])
    def test_invalid(self, name):
        with pytest.raises(ValueError, match="not a valid identifier"):
            validate_identifier(name)

    def test_quote_escapes_double_quotes(self):
        assert quote_identifier('we"ird') == '"we""ird"'


class TestSettings:
    BASE: ClassVar[dict[str, Any]] = {
        "_env_file": None,
        "database_url": "postgresql+psycopg://u:p@h/db",
    }

    def test_defaults(self):
        settings = Settings(**self.BASE)
        assert settings.warehouse_schema == "warehouse"
        assert settings.output_dir == Path("output")

    @pytest.mark.parametrize(
        "override",
        [
            {"database_url": "postgresql://u:p@h/db"},
            {"warehouse_schema": "bad schema"},
            {"load_chunk_size": 0},
        ],
    )
    def test_rejects_invalid(self, override):
        with pytest.raises(ValueError):  # noqa: PT011 - pydantic ValidationError
            Settings(**{**self.BASE, **override})


def test_quality_gate_error_lists_checks():
    error = QualityGateError(["unique:id", "not_null:x"])
    assert error.failed_checks == ["unique:id", "not_null:x"]
    assert "unique:id, not_null:x" in str(error)
