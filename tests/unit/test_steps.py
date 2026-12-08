import pandas as pd
import pytest
from pydantic import TypeAdapter

from dataflow.core.dataset import Dataset, sandbox
from dataflow.core.errors import TransformError
from dataflow.pipeline.spec import SqlModel, StepSpec
from dataflow.steps.elt import fetch, load_raw, run_model
from dataflow.steps.etl import apply_step, cast_series

STEP = TypeAdapter(StepSpec)


@pytest.fixture
def con():
    connection = sandbox()
    yield connection
    connection.close()


def run(data, con, **step):
    return apply_step(data, STEP.validate_python(step), con)


def text_frame(**columns):
    return pd.DataFrame({k: pd.Series(v, dtype="str") for k, v in columns.items()})


class TestCast:
    def test_int_rejects_text_and_fractions(self):
        series = cast_series(
            pd.Series(["1", " 2 ", "two", "1.5", None, "3.0"], dtype="str"), "int", None
        )
        assert series.dtype == "Int64"
        assert series.tolist()[:2] == [1, 2]
        assert series.isna().tolist() == [False, False, True, True, True, False]

    def test_float_and_str(self):
        assert cast_series(pd.Series(["1.5", "x"]), "float", None).isna().tolist() == [False, True]
        assert cast_series(pd.Series([1, 2]), "str", None).tolist() == ["1", "2"]

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("yes", True),
            ("N", False),
            ("1", True),
            ("false", False),
            ("maybe", None),
            (None, None),
            (True, True),
        ],
    )
    def test_bool_spellings(self, raw, expected):
        value = cast_series(pd.Series([raw], dtype=object), "bool", None).iloc[0]
        assert (value is pd.NA and expected is None) or value == expected

    def test_dates_use_iso_or_explicit_format(self):
        iso = cast_series(pd.Series(["2026-01-31", "2026-02-30", "31/01/2026"]), "date", None)
        assert iso.isna().tolist() == [False, True, True]
        custom = cast_series(pd.Series(["31/01/2026"]), "date", "%d/%m/%Y")
        assert custom.iloc[0] == pd.Timestamp("2026-01-31")
        stamp = cast_series(pd.Series(["2026-01-31T10:30:00"]), "datetime", None)
        assert stamp.iloc[0].hour == 10

    def test_step_counts_coerced_values_and_tracks_dates(self, con):
        data = Dataset(text_frame(d=["2026-01-01", "bad"], n=["1", "x"]))
        outcome = run(data, con, op="cast", columns={"d": "date", "n": "int"})
        assert outcome.details == {"coerced_to_null": {"d": 1, "n": 1}}
        assert outcome.dataset.date_columns == {"d"}
        recast = run(outcome.dataset, con, op="cast", columns={"d": "str"})
        assert recast.dataset.date_columns == set()


class TestTextSteps:
    def test_strip_all_text_columns_and_blank_to_null(self, con):
        frame = text_frame(a=["  x ", "   ", None])
        frame["n"] = [1, 2, 3]
        outcome = run(Dataset(frame), con, op="strip_whitespace")
        assert outcome.dataset.frame["a"].tolist()[0] == "x"
        assert outcome.dataset.frame["a"].isna().tolist() == [False, True, True]
        assert outcome.details == {"blank_to_null": 1}
        assert outcome.dataset.frame["n"].tolist() == [1, 2, 3]

    def test_strip_selected_columns_keeping_blanks(self, con):
        outcome = run(
            Dataset(text_frame(a=[" x "], b=[" y "])),
            con,
            op="strip_whitespace",
            columns=["a"],
            empty_as_null=False,
        )
        assert outcome.dataset.frame.iloc[0].tolist() == ["x", " y "]

    @pytest.mark.parametrize(
        ("case", "expected"), [("lower", "ana b"), ("upper", "ANA B"), ("title", "Ana B")]
    )
    def test_normalize_case(self, con, case, expected):
        outcome = run(
            Dataset(text_frame(n=["aNa b", None])),
            con,
            op="normalize_case",
            columns=["n"],
            case=case,
        )
        assert outcome.dataset.frame["n"].iloc[0] == expected
        assert pd.isna(outcome.dataset.frame["n"].iloc[1])

    def test_replace_values_only_touches_matches(self, con):
        outcome = run(
            Dataset(text_frame(c=["SPAIN", "ES", None, "PERU"])),
            con,
            op="replace_values",
            column="c",
            mapping={"SPAIN": "ES", "PERU": "PE"},
        )
        assert outcome.dataset.frame["c"].tolist()[:2] == ["ES", "ES"]
        assert outcome.dataset.frame["c"].tolist()[3] == "PE"
        assert outcome.details == {"values_replaced": 2}

    def test_replace_values_on_numbers(self, con):
        outcome = run(
            Dataset(pd.DataFrame({"n": [1, 2]})),
            con,
            op="replace_values",
            column="n",
            mapping={"1": 10},
        )
        assert outcome.dataset.frame["n"].tolist() == [10, 2]


class TestShapeSteps:
    def test_rename_select_drop_keep_date_columns(self, con):
        data = Dataset(
            pd.DataFrame({"Day": pd.to_datetime(["2026-01-01"]), "x": [1], "y": [2]}), {"Day"}
        )
        renamed = run(data, con, op="rename", columns={"Day": "day"}).dataset
        assert renamed.date_columns == {"day"}
        selected = run(renamed, con, op="select", columns=["day", "x"]).dataset
        assert list(selected.frame.columns) == ["day", "x"]
        dropped = run(selected, con, op="drop_columns", columns=["day"]).dataset
        assert dropped.date_columns == set()

    def test_null_handling(self, con):
        data = Dataset(pd.DataFrame({"a": [1.0, None, None], "b": ["x", "y", None]}))
        filled = run(data, con, op="fill_null", values={"a": 0})
        assert filled.dataset.frame["a"].tolist() == [1.0, 0.0, 0.0]
        assert filled.details == {"filled": {"a": 2}}
        dropped = run(data, con, op="drop_null", columns=["b"])
        assert dropped.dataset.rows == 2
        assert dropped.details == {"rows_removed": 1}

    def test_drop_duplicates_by_key_keeping_last(self, con):
        data = Dataset(pd.DataFrame({"id": [1, 1, 2], "v": ["old", "new", "x"]}))
        outcome = run(data, con, op="drop_duplicates", columns=["id"], keep="last")
        assert outcome.dataset.frame["v"].tolist() == ["new", "x"]
        assert run(data, con, op="drop_duplicates").dataset.rows == 3

    def test_unknown_columns_are_reported(self, con):
        with pytest.raises(TransformError, match=r"select: unknown column\(s\) \['nope'\]"):
            run(Dataset(pd.DataFrame({"a": [1]})), con, op="select", columns=["nope"])


class TestSqlSteps:
    def test_filter(self, con):
        outcome = run(Dataset(pd.DataFrame({"q": [1, -1, 3]})), con, op="filter", condition="q > 0")
        assert outcome.dataset.frame["q"].tolist() == [1, 3]
        assert outcome.details == {"rows_removed": 1}

    def test_derive_adds_and_replaces_columns(self, con):
        data = Dataset(
            pd.DataFrame({"q": [2], "p": [1.5], "d": pd.to_datetime(["2026-01-01"])}), {"d"}
        )
        outcome = run(
            data,
            con,
            op="derive",
            columns={"total": "q * p", "q": "q + 1", "d": "d + INTERVAL 1 DAY"},
        )
        frame = outcome.dataset.frame
        assert list(frame.columns) == ["q", "p", "d", "total"]
        assert frame.iloc[0][["q", "total"]].tolist() == [3, 3.0]
        assert outcome.dataset.date_columns == set()  # overwritten by an expression

    def test_sql_errors_become_transform_errors(self, con):
        with pytest.raises(TransformError, match="filter:"):
            run(Dataset(pd.DataFrame({"q": [1]})), con, op="filter", condition="nope > 0")

    def test_sandbox_blocks_file_access(self, con, tmp_path):
        secret = tmp_path / "secret.csv"
        secret.write_text("a\n1\n", encoding="utf-8")
        with pytest.raises(TransformError, match="disabled"):
            run(
                Dataset(pd.DataFrame({"q": [1]})),
                con,
                op="filter",
                condition=f"q IN (SELECT a FROM read_csv('{secret.as_posix()}'))",
            )


class TestElt:
    def test_models_run_in_order_and_dates_round_trip(self, con):
        orders = Dataset(
            pd.DataFrame(
                {"day": pd.to_datetime(["2026-01-01", "2026-01-01", "2026-01-02"]), "v": [1, 2, 3]}
            ),
            {"day"},
        )
        load_raw(con, {"orders": orders})
        assert (
            run_model(
                con, SqlModel(name="daily", sql="SELECT day, sum(v) AS v FROM orders GROUP BY day;")
            )
            == 2
        )
        result = fetch(con, "daily")
        assert result.date_columns == {"day"}
        assert sorted(result.frame["v"].tolist()) == [3, 3]

    def test_model_errors_name_the_model(self, con):
        with pytest.raises(TransformError, match="model 'broken'"):
            run_model(con, SqlModel(name="broken", sql="SELECT * FROM missing_table"))
