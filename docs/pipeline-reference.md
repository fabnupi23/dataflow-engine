# Pipeline reference

This page is for people who write pipeline files. A pipeline is a YAML file validated by
Pydantic ([`pipeline/spec.py`](../src/dataflow/pipeline/spec.py)).

Validation is strict:

- unknown keys are rejected;
- table, schema and column names must be plain SQL identifiers (letters, digits and
  underscores; at most 63 characters; not starting with a digit).

Run `dataflow validate <file>` to check a file without executing it. Each error names the
offending field, for example `steps.1.cast.columns.order_id`.

```yaml
name: orders                 # identifier; used for tracking, reports and output folders
description: Free text shown in the report.
mode: etl                    # etl (default) or elt
source: { … }                # ETL: exactly one source
sources: { name: { … } }     # ELT: one or more named sources
steps: [ … ]                 # ETL only: pandas transformations, in order
models: [ … ]                # ELT only: SQL models, in order
quality: [ … ]               # data quality checks (optional)
sink: { … }                  # where the result goes
```

Relative paths are resolved against the folder of the pipeline file.

## Sources

| `type` | Options | Notes |
|--------|---------|-------|
| `csv` | `path`, `delimiter` (`,`), `encoding` (`utf-8`) | **All columns are read as text.** Assign types with a `cast` step, so identifiers keep their leading zeros and one bad value cannot change a column's type. |
| `json` | `path`, `lines` (`true`) | JSON Lines by default. JSON types are kept as they are. |
| `parquet` | `path` | Column types come from the file. DATE columns are tracked as dates. |
| `postgres` | `table`, `schema` (default: `DATAFLOW_WAREHOUSE_SCHEMA`) | Reads a whole table. DATE columns are tracked as dates. |

## ETL steps (`mode: etl`)

| `op` | Options | Effect |
|------|---------|--------|
| `rename` | `columns: {old: new}` | Renames columns. Old names may be any text, such as a CSV header with spaces. |
| `select` | `columns: [...]` | Keeps these columns, in this order. |
| `drop_columns` | `columns: [...]` | Removes columns. |
| `strip_whitespace` | `columns` (default: all text columns), `empty_as_null` (`true`) | Trims text values. Blank values become null. |
| `normalize_case` | `columns`, `case`: `lower` \| `upper` \| `title` | Changes the case of text. |
| `replace_values` | `column`, `mapping: {from: to}` | Maps values, compared as text. Values without a mapping are left unchanged. |
| `cast` | `columns: {col: type}`, `date_format` | Converts types (see the next table). **Values that cannot be converted become null and are counted** in the step details (`coerced_to_null`). |
| `fill_null` | `values: {col: value}` | Replaces nulls. |
| `drop_null` | `columns` | Removes rows with a null in any of the columns. |
| `drop_duplicates` | `columns` (default: all), `keep`: `first` \| `last` | Removes duplicate rows. |
| `filter` | `condition` | Keeps the rows for which the SQL condition is true, for example `quantity > 0 AND status <> 'test'`. |
| `derive` | `columns: {col: sql_expression}` | Adds a column, or replaces it if it already exists, for example `total: round(quantity * unit_price, 2)`. |

`filter` and `derive` use the DuckDB SQL dialect and run in the sandbox described in
[security.md](security.md).

### Cast types

| Type | Accepts | Result |
|------|---------|--------|
| `int` | Integers or integral decimals (`"3"`, `"3.0"`); `"1.5"` and `"two"` become null | nullable `Int64` → `BIGINT` |
| `float` | Numbers | `float64` → `DOUBLE PRECISION` |
| `str` | Anything | text |
| `bool` | `true/false`, `t/f`, `yes/no`, `y/n`, `1/0` (any case) | nullable boolean |
| `date` | ISO 8601, or `date_format` (strftime) when given | **`DATE`** in PostgreSQL and Parquet |
| `datetime` | ISO 8601, or `date_format` | timestamp |

## ELT models (`mode: elt`)

Each source is first loaded into an in-memory DuckDB database as a table named after its
key in `sources`. The models then run in order:

```yaml
models:
  - name: completed_orders               # becomes a table that later models can query
    sql: SELECT * FROM orders WHERE status = 'completed'
  - name: daily_sales                    # the LAST model is the pipeline's output
    sql: SELECT order_date, sum(total) AS revenue FROM completed_orders GROUP BY 1
```

Every model must be a `SELECT` statement. The engine materialises it with
`CREATE OR REPLACE TABLE <name> AS …`. Model names must not repeat, and must not reuse a
source's name.

> **Tip:** in DuckDB, `sum()` of a BIGINT returns `HUGEINT`, which pandas turns into a
> float. Cast it back where an integer is wanted: `sum(quantity)::BIGINT`.

## Quality checks

Every check accepts `severity` (`error` by default, or `warn`) and an optional `name`. The
default name is `<type>:<column(s)>`.

### Row checks

Row checks accept `quarantine: true`.

| `type` | Options | A row fails when… |
|--------|---------|-------------------|
| `not_null` | `column` | the value is null |
| `range` | `column`, `min` and/or `max` | the value is outside the bounds, or is not a number |
| `regex` | `column`, `pattern` | the value does not fully match the pattern |
| `allowed_values` | `column`, `values: [...]` | the value is not in the list (compared as text) |

Null values only fail `not_null`. Combine a check with `not_null` to reject nulls as well.

### Dataset checks

| `type` | Options | Fails when… |
|--------|---------|-------------|
| `unique` | `columns: [...]` | a combination of the columns appears more than once |
| `row_count` | `min` and/or `max` | the number of rows is out of range |
| `schema` | `columns: [...]`, `exact` (`false`) | a column is missing; with `exact`, also when there are extra columns |

### How checks run

1. **Quarantine checks** run first, on the transformed data:
   - Rows that fail any of them are removed.
   - Those rows are written to `output/<pipeline>/<run_id>/rejected.csv`, with a
     `_rejected_by` column that lists the checks they failed.
2. **All other checks** run on the remaining rows.
3. **The quality gate.** If any check with `severity: error` (and no quarantine) fails:
   - the run fails at the *quality* stage;
   - **nothing is loaded**;
   - the report shows which checks failed.

   A failing `warn` check is recorded and reported, but never blocks the run.

## Sinks

| `type` | Options | Behaviour |
|--------|---------|-----------|
| `postgres` | `table`, `schema`, `mode`, `key` | Loads in **one transaction**, so a failed load leaves the target unchanged. Creates the schema if needed. |
| `parquet` | `path` | Writes a Parquet file (DATE columns kept as DATE). |
| `csv` | `path` | Writes a CSV file (dates as `YYYY-MM-DD`). |

The PostgreSQL `mode` option:

- **`replace`** (default): recreates the table with the new data.
- **`append`**: inserts the rows, creating the table if it doesn't exist.
- **`upsert`**: requires `key`.
  - On the first load, the table is created with a `UNIQUE (key)` constraint.
  - Later loads go through a staging table and `INSERT … ON CONFLICT (key) DO UPDATE`.
    Re-running a pipeline is therefore idempotent.
  - Duplicate keys within one batch are rejected before anything is written.

Column names must be valid identifiers before loading. Use a `rename` step for headers
such as `Order ID`.
