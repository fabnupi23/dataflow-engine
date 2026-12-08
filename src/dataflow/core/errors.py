"""Exception hierarchy. Each error knows which pipeline stage raised it."""

from __future__ import annotations


class DataFlowError(Exception):
    """Base class for expected, user-facing failures."""


class PipelineConfigError(DataFlowError):
    """The pipeline file is missing, malformed or invalid."""


class ExtractError(DataFlowError):
    """A source could not be read."""


class TransformError(DataFlowError):
    """A transformation step or SQL model failed."""


class QualityGateError(DataFlowError):
    """One or more checks with severity ``error`` failed; nothing was loaded."""

    def __init__(self, failed_checks: list[str]) -> None:
        self.failed_checks = failed_checks
        super().__init__("Data quality checks failed: " + ", ".join(failed_checks))


class LoadError(DataFlowError):
    """The sink rejected the data."""
