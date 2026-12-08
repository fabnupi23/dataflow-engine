"""Data quality checks.

Evaluation order:

1. Row checks with ``quarantine: true`` run on the incoming data. Rows failing any of
   them are removed and returned as *rejected* rows, tagged with the failed checks.
2. Every other check runs on the remaining rows.

A failed check with severity ``error`` (and no quarantine) fails the quality gate, so
nothing is loaded. A ``warn`` check is reported but never blocks the run.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

import pandas as pd

from dataflow.core.dataset import Dataset
from dataflow.pipeline import spec as s

Action = Literal["none", "quarantined", "failed", "warned"]
MAX_EXAMPLES = 5


@dataclass(slots=True)
class CheckResult:
    name: str
    type: str
    severity: s.Severity
    passed: bool
    failed_rows: int
    action: Action
    column: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def blocking(self) -> bool:
        return self.action == "failed"


@dataclass(slots=True)
class QualityOutcome:
    dataset: Dataset
    rejected: pd.DataFrame
    results: list[CheckResult]

    @property
    def blocking_checks(self) -> list[str]:
        return [r.name for r in self.results if r.blocking]


def check_name(check: s.CheckSpec) -> str:
    if check.name:
        return check.name
    if isinstance(check, s.UniqueCheck | s.SchemaCheck):
        return f"{check.type}:{','.join(check.columns)}"
    if isinstance(check, s.RowCountCheck):
        return check.type
    return f"{check.type}:{check.column}"


def _examples(values: pd.Series) -> list[Any]:
    distinct = values.dropna().astype("str").drop_duplicates().head(MAX_EXAMPLES)
    return distinct.tolist()


# ---------------------------------------------------------------- row checks
def _row_failures(frame: pd.DataFrame, check: s.CheckSpec) -> pd.Series:
    """Boolean mask of rows that fail a row-level check. Nulls only fail ``not_null``."""
    column = frame[check.column]  # type: ignore[union-attr]
    present = column.notna()
    if isinstance(check, s.NotNullCheck):
        return ~present
    if isinstance(check, s.RangeCheck):
        numbers = pd.to_numeric(column, errors="coerce")
        bad = present & numbers.isna()  # not a number at all
        if check.min is not None:
            bad |= numbers < check.min
        if check.max is not None:
            bad |= numbers > check.max
        return bad.fillna(False).astype(bool)
    if isinstance(check, s.RegexCheck):
        matches = column.astype("str").str.fullmatch(check.pattern)
        return (present & ~matches.fillna(False).astype(bool)).astype(bool)
    assert isinstance(check, s.AllowedValuesCheck)
    allowed = {str(v) for v in check.values}
    return (present & ~column.astype("str").isin(allowed)).astype(bool)


def _row_result(check: s.CheckSpec, failures: pd.Series, frame: pd.DataFrame) -> CheckResult:
    count = int(failures.sum())
    quarantine = bool(getattr(check, "quarantine", False))
    if count == 0:
        action: Action = "none"
    elif quarantine:
        action = "quarantined"
    else:
        action = "failed" if check.severity == "error" else "warned"
    column: str = check.column  # type: ignore[union-attr]
    details: dict[str, Any] = {"checked_rows": len(frame)}
    if count and not isinstance(check, s.NotNullCheck):
        details["examples"] = _examples(frame.loc[failures, column])
    return CheckResult(
        name=check_name(check),
        type=check.type,
        severity=check.severity,
        passed=count == 0,
        failed_rows=count,
        action=action,
        column=column,
        details=details,
    )


def _missing_column(check: s.CheckSpec, column: str) -> CheckResult:
    return CheckResult(
        name=check_name(check),
        type=check.type,
        severity=check.severity,
        passed=False,
        failed_rows=0,
        action="failed" if check.severity == "error" else "warned",
        column=column,
        details={"error": f"column {column!r} does not exist"},
    )


# ------------------------------------------------------------ dataset checks
def _dataset_result(check: s.CheckSpec, frame: pd.DataFrame) -> CheckResult:
    details: dict[str, Any] = {}
    failed_rows = 0
    if isinstance(check, s.UniqueCheck):
        missing = [c for c in check.columns if c not in frame.columns]
        if missing:
            details["error"] = f"column(s) {missing} do not exist"
            passed = False
        else:
            duplicated = frame.duplicated(subset=list(check.columns), keep=False)
            failed_rows = int(duplicated.sum())
            passed = failed_rows == 0
            if failed_rows:
                keys = frame.loc[duplicated, list(check.columns)].drop_duplicates()
                details["duplicate_keys"] = len(keys)
                details["examples"] = keys.head(MAX_EXAMPLES).astype("str").to_dict("records")
    elif isinstance(check, s.RowCountCheck):
        rows = len(frame)
        details["rows"] = rows
        passed = (check.min is None or rows >= check.min) and (
            check.max is None or rows <= check.max
        )
    else:
        assert isinstance(check, s.SchemaCheck)
        missing = [c for c in check.columns if c not in frame.columns]
        extra = [c for c in frame.columns if c not in check.columns] if check.exact else []
        if missing:
            details["missing_columns"] = missing
        if extra:
            details["unexpected_columns"] = [str(c) for c in extra]
        passed = not missing and not extra
    action: Action = "none" if passed else ("failed" if check.severity == "error" else "warned")
    return CheckResult(
        name=check_name(check),
        type=check.type,
        severity=check.severity,
        passed=passed,
        failed_rows=failed_rows,
        action=action,
        details=details,
    )


_ROW_CHECKS = (s.NotNullCheck, s.RangeCheck, s.RegexCheck, s.AllowedValuesCheck)


def run_checks(data: Dataset, checks: Sequence[s.CheckSpec]) -> QualityOutcome:
    frame = data.frame.reset_index(drop=True)
    results: list[CheckResult] = []

    # 1. quarantine checks, all evaluated on the incoming rows
    rejected_mask = pd.Series(False, index=frame.index)
    reasons: dict[int, list[str]] = {}
    for check in checks:
        if not (isinstance(check, _ROW_CHECKS) and check.quarantine):
            continue
        if check.column not in frame.columns:
            results.append(_missing_column(check, check.column))
            continue
        failures = _row_failures(frame, check)
        results.append(_row_result(check, failures, frame))
        for row in failures.index[failures]:
            reasons.setdefault(int(row), []).append(check_name(check))
        rejected_mask |= failures

    rejected = frame.loc[rejected_mask].copy()
    rejected["_rejected_by"] = ["; ".join(reasons[int(row)]) for row in rejected.index]
    clean = frame.loc[~rejected_mask].reset_index(drop=True)

    # 2. every other check, on the rows that survived
    for check in checks:
        if isinstance(check, _ROW_CHECKS):
            if check.quarantine:
                continue
            if check.column not in clean.columns:
                results.append(_missing_column(check, check.column))
                continue
            results.append(_row_result(check, _row_failures(clean, check), clean))
        else:
            results.append(_dataset_result(check, clean))

    return QualityOutcome(data.with_frame(clean), rejected.reset_index(drop=True), results)
