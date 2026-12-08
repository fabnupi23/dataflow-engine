import pandas as pd
import pytest
from pydantic import TypeAdapter

from dataflow.core.dataset import Dataset
from dataflow.pipeline.spec import CheckSpec
from dataflow.quality.checks import check_name, run_checks

CHECKS = TypeAdapter(list[CheckSpec])


def evaluate(frame, *checks):
    return run_checks(Dataset(frame), CHECKS.validate_python(list(checks)))


@pytest.fixture
def orders():
    return pd.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "qty": [1, -2, None, 4, 50],
            "email": ["a@x.io", "bad", None, "b@y.io", "c@z.io"],
            "status": ["paid", "paid", "lost", "refunded", "paid"],
        }
    )


class TestRowChecks:
    def test_pass(self, orders):
        result = evaluate(orders, {"type": "not_null", "column": "id"}).results[0]
        assert (result.passed, result.action, result.failed_rows) == (True, "none", 0)

    def test_error_severity_blocks(self, orders):
        outcome = evaluate(orders, {"type": "not_null", "column": "qty"})
        assert outcome.blocking_checks == ["not_null:qty"]
        assert outcome.dataset.rows == 5  # nothing removed without quarantine

    def test_warn_severity_never_blocks(self, orders):
        outcome = evaluate(orders, {"type": "not_null", "column": "qty", "severity": "warn"})
        assert outcome.results[0].action == "warned"
        assert outcome.blocking_checks == []

    def test_range_ignores_nulls_and_flags_non_numbers(self):
        frame = pd.DataFrame({"v": ["1", "x", None, "99"]})
        result = evaluate(frame, {"type": "range", "column": "v", "min": 0, "max": 10}).results[0]
        assert result.failed_rows == 2
        assert result.details["examples"] == ["x", "99"]

    def test_regex_and_allowed_values(self, orders):
        outcome = evaluate(
            orders,
            {"type": "regex", "column": "email", "pattern": r"[^@\s]+@[^@\s]+\.\w+"},
            {"type": "allowed_values", "column": "status", "values": ["paid", "refunded"]},
        )
        assert [r.failed_rows for r in outcome.results] == [1, 1]
        assert outcome.results[1].details["examples"] == ["lost"]

    def test_allowed_values_compare_as_text(self):
        result = evaluate(
            pd.DataFrame({"n": [1, 2, 3]}),
            {"type": "allowed_values", "column": "n", "values": [1, 2]},
        )
        assert result.results[0].failed_rows == 1

    def test_missing_column_fails_the_check(self, orders):
        outcome = evaluate(
            orders,
            {"type": "not_null", "column": "nope", "severity": "warn"},
            {"type": "not_null", "column": "gone", "quarantine": True},
        )
        assert [r.action for r in outcome.results] == ["failed", "warned"]
        assert "does not exist" in outcome.results[1].details["error"]


class TestQuarantine:
    def test_failing_rows_are_removed_with_their_reasons(self, orders):
        outcome = evaluate(
            orders,
            {"type": "not_null", "column": "qty", "quarantine": True},
            {
                "type": "range",
                "column": "qty",
                "min": 1,
                "quarantine": True,
                "name": "positive_qty",
            },
            {
                "type": "allowed_values",
                "column": "status",
                "values": ["paid", "refunded"],
                "quarantine": True,
            },
        )
        assert outcome.dataset.frame["id"].tolist() == [1, 4, 5]
        assert outcome.rejected[["id", "_rejected_by"]].values.tolist() == [
            [2, "positive_qty"],
            [3, "not_null:qty; allowed_values:status"],
        ]
        assert [r.action for r in outcome.results] == ["quarantined"] * 3
        assert outcome.blocking_checks == []

    def test_other_checks_run_on_the_surviving_rows(self, orders):
        outcome = evaluate(
            orders,
            {"type": "range", "column": "qty", "max": 10},
            {"type": "not_null", "column": "qty", "quarantine": True},
        )
        # The range check sees rows 1, 2, 4, 5 (row 3 was quarantined) and flags 50.
        assert outcome.results[1].failed_rows == 1
        assert outcome.results[1].details["checked_rows"] == 4


class TestDatasetChecks:
    def test_unique(self):
        frame = pd.DataFrame({"a": [1, 1, 2, 2, 3], "b": ["x", "x", "y", "z", "w"]})
        result = evaluate(frame, {"type": "unique", "columns": ["a", "b"]}).results[0]
        assert (result.passed, result.failed_rows) == (False, 2)
        assert result.details["duplicate_keys"] == 1
        assert result.details["examples"] == [{"a": "1", "b": "x"}]
        missing = evaluate(frame, {"type": "unique", "columns": ["zz"]}).results[0]
        assert not missing.passed

    @pytest.mark.parametrize(
        ("bounds", "passed"), [({"min": 3}, True), ({"min": 6}, False), ({"max": 4}, False)]
    )
    def test_row_count(self, orders, bounds, passed):
        result = evaluate(orders, {"type": "row_count", **bounds}).results[0]
        assert result.passed is passed
        assert result.details == {"rows": 5}

    def test_schema(self, orders):
        loose = evaluate(orders, {"type": "schema", "columns": ["id", "qty"]}).results[0]
        assert loose.passed
        exact = evaluate(
            orders, {"type": "schema", "columns": ["id", "qty", "missing"], "exact": True}
        ).results[0]
        assert exact.details == {
            "missing_columns": ["missing"],
            "unexpected_columns": ["email", "status"],
        }


def test_default_check_names():
    checks = CHECKS.validate_python(
        [
            {"type": "unique", "columns": ["a", "b"]},
            {"type": "row_count", "min": 1},
            {"type": "not_null", "column": "c"},
            {"type": "not_null", "column": "c", "name": "custom"},
        ]
    )
    assert [check_name(c) for c in checks] == ["unique:a,b", "row_count", "not_null:c", "custom"]
