"""Pipeline specification: the validated, typed form of a pipeline YAML file."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from dataflow.core.identifiers import validate_identifier

Identifier = Annotated[str, AfterValidator(validate_identifier)]
ColumnList = Annotated[list[Identifier], Field(min_length=1)]
CastType = Literal["int", "float", "str", "bool", "date", "datetime"]


class _Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# ------------------------------------------------------------------ sources
class CsvSource(_Spec):
    type: Literal["csv"]
    path: Path
    delimiter: str = Field(default=",", min_length=1, max_length=1)
    encoding: str = "utf-8"


class JsonSource(_Spec):
    type: Literal["json"]
    path: Path
    lines: bool = Field(default=True, description="JSON Lines (one object per line)")


class ParquetSource(_Spec):
    type: Literal["parquet"]
    path: Path


class PostgresSource(_Spec):
    type: Literal["postgres"]
    table: Identifier
    schema_: Identifier | None = Field(default=None, alias="schema")


SourceSpec = Annotated[
    CsvSource | JsonSource | ParquetSource | PostgresSource, Field(discriminator="type")
]


# -------------------------------------------------------------- ETL steps
class RenameStep(_Spec):
    op: Literal["rename"]
    columns: dict[str, Identifier] = Field(min_length=1)


class SelectStep(_Spec):
    op: Literal["select"]
    columns: ColumnList


class DropColumnsStep(_Spec):
    op: Literal["drop_columns"]
    columns: ColumnList


class StripWhitespaceStep(_Spec):
    op: Literal["strip_whitespace"]
    columns: list[Identifier] | None = Field(default=None, description="Default: all text columns")
    empty_as_null: bool = Field(default=True, description="Turn blank strings into nulls")


class NormalizeCaseStep(_Spec):
    op: Literal["normalize_case"]
    columns: ColumnList
    case: Literal["lower", "upper", "title"] = "lower"


class CastStep(_Spec):
    op: Literal["cast"]
    columns: dict[Identifier, CastType] = Field(min_length=1)
    date_format: str | None = Field(default=None, description="strftime format, e.g. %Y-%m-%d")


class FillNullStep(_Spec):
    op: Literal["fill_null"]
    values: dict[Identifier, str | int | float | bool] = Field(min_length=1)


class DropNullStep(_Spec):
    op: Literal["drop_null"]
    columns: ColumnList


class DropDuplicatesStep(_Spec):
    op: Literal["drop_duplicates"]
    columns: list[Identifier] | None = Field(default=None, description="Default: all columns")
    keep: Literal["first", "last"] = "first"


class ReplaceValuesStep(_Spec):
    op: Literal["replace_values"]
    column: Identifier
    mapping: dict[str, str | int | float | bool | None] = Field(min_length=1)


class FilterStep(_Spec):
    op: Literal["filter"]
    condition: str = Field(min_length=1, description="SQL boolean expression (DuckDB dialect)")


class DeriveStep(_Spec):
    op: Literal["derive"]
    columns: dict[Identifier, str] = Field(
        min_length=1, description="New column → SQL expression (DuckDB dialect)"
    )


StepSpec = Annotated[
    RenameStep
    | SelectStep
    | DropColumnsStep
    | StripWhitespaceStep
    | NormalizeCaseStep
    | CastStep
    | FillNullStep
    | DropNullStep
    | DropDuplicatesStep
    | ReplaceValuesStep
    | FilterStep
    | DeriveStep,
    Field(discriminator="op"),
]


# ------------------------------------------------------------- ELT models
class SqlModel(_Spec):
    name: Identifier
    sql: str = Field(min_length=1, description="SELECT statement over sources and earlier models")


# ---------------------------------------------------------------- quality
Severity = Literal["error", "warn"]


class _Check(_Spec):
    severity: Severity = "error"
    name: str | None = Field(default=None, max_length=120)


class _RowCheck(_Check):
    """Evaluated per row; failing rows can be quarantined instead of failing the run."""

    column: Identifier
    quarantine: bool = False


class NotNullCheck(_RowCheck):
    type: Literal["not_null"]


class RangeCheck(_RowCheck):
    type: Literal["range"]
    min: float | None = None
    max: float | None = None

    @model_validator(mode="after")
    def _has_bound(self) -> RangeCheck:
        if self.min is None and self.max is None:
            raise ValueError("range check needs min, max or both")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("range check min must not exceed max")
        return self


class RegexCheck(_RowCheck):
    type: Literal["regex"]
    pattern: str = Field(min_length=1, max_length=500)

    @field_validator("pattern")
    @classmethod
    def _compiles(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"invalid regular expression: {exc}") from exc
        return value


class AllowedValuesCheck(_RowCheck):
    type: Literal["allowed_values"]
    values: list[str | int | float | bool] = Field(min_length=1)


class UniqueCheck(_Check):
    type: Literal["unique"]
    columns: ColumnList


class RowCountCheck(_Check):
    type: Literal["row_count"]
    min: int | None = Field(default=None, ge=0)
    max: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def _has_bound(self) -> RowCountCheck:
        if self.min is None and self.max is None:
            raise ValueError("row_count check needs min, max or both")
        return self


class SchemaCheck(_Check):
    type: Literal["schema"]
    columns: ColumnList
    exact: bool = Field(default=False, description="Fail if there are additional columns")


CheckSpec = Annotated[
    NotNullCheck
    | RangeCheck
    | RegexCheck
    | AllowedValuesCheck
    | UniqueCheck
    | RowCountCheck
    | SchemaCheck,
    Field(discriminator="type"),
]


# ------------------------------------------------------------------ sinks
class PostgresSink(_Spec):
    type: Literal["postgres"]
    table: Identifier
    schema_: Identifier | None = Field(default=None, alias="schema")
    mode: Literal["replace", "append", "upsert"] = "replace"
    key: list[Identifier] | None = None

    @model_validator(mode="after")
    def _upsert_needs_key(self) -> PostgresSink:
        if self.mode == "upsert" and not self.key:
            raise ValueError("upsert mode requires a key")
        return self


class ParquetSink(_Spec):
    type: Literal["parquet"]
    path: Path


class CsvSink(_Spec):
    type: Literal["csv"]
    path: Path


SinkSpec = Annotated[PostgresSink | ParquetSink | CsvSink, Field(discriminator="type")]


# --------------------------------------------------------------- pipeline
class PipelineSpec(_Spec):
    name: Identifier
    description: str = ""
    mode: Literal["etl", "elt"] = "etl"
    # ETL: exactly one source. ELT: one or more, each exposed to SQL under its key.
    source: SourceSpec | None = None
    sources: dict[Identifier, SourceSpec] | None = None
    steps: list[StepSpec] = Field(default_factory=list)
    models: list[SqlModel] = Field(default_factory=list)
    quality: list[CheckSpec] = Field(default_factory=list)
    sink: SinkSpec

    @model_validator(mode="after")
    def _mode_rules(self) -> PipelineSpec:
        if self.mode == "etl":
            if self.source is None or self.sources is not None:
                raise ValueError("ETL pipelines need exactly one 'source'")
            if self.models:
                raise ValueError("'models' are only allowed in ELT pipelines")
        else:
            if not self.sources or self.source is not None:
                raise ValueError("ELT pipelines need 'sources' (a mapping of name → source)")
            if not self.models:
                raise ValueError("ELT pipelines need at least one SQL model")
            if self.steps:
                raise ValueError("'steps' are only allowed in ETL pipelines")
            names = [m.name for m in self.models]
            clashes = set(names) & set(self.sources) | {n for n in names if names.count(n) > 1}
            if clashes:
                raise ValueError(f"duplicate model/source names: {sorted(clashes)}")
        return self

    @field_validator("quality")
    @classmethod
    def _unique_check_names(cls, checks: list[Any]) -> list[Any]:
        names = [c.name for c in checks if c.name]
        duplicates = {n for n in names if names.count(n) > 1}
        if duplicates:
            raise ValueError(f"duplicate check names: {sorted(duplicates)}")
        return checks

    def source_specs(self) -> dict[str, SourceSpec]:
        """Sources by name; an ETL pipeline's single source is called ``source``."""
        if self.sources is not None:
            return dict(self.sources)
        assert self.source is not None
        return {"source": self.source}
