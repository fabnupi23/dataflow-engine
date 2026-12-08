# DataFlow Engine

[![CI](https://github.com/fabnupi23/dataflow-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/fabnupi23/dataflow-engine/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-3776AB)
![pandas](https://img.shields.io/badge/pandas-3-150458)
![DuckDB](https://img.shields.io/badge/DuckDB-2-FFF000)
![License](https://img.shields.io/badge/license-MIT-green)

**DataFlow Engine runs declarative ETL/ELT pipelines in Python.** Each pipeline is a YAML
file. The engine:

- extracts data from CSV, JSON, Parquet or PostgreSQL;
- cleans and transforms it with **pandas** (ETL) or with **SQL models in DuckDB** (ELT);
- enforces **data quality rules**, quarantining bad rows or blocking bad datasets;
- loads the result into **PostgreSQL**, idempotently, or into Parquet or CSV files;
- records every run, step and check in PostgreSQL;
- produces an HTML data-quality report for each run.

![Data quality report of a run](docs/images/quality-report.png)

---

## Table of contents

1. [Objectives](#objectives)
2. [Features](#features)
3. [Architecture](#architecture)
4. [Technology stack](#technology-stack)
5. [Getting started](#getting-started)
6. [Writing a pipeline](#writing-a-pipeline)
7. [CLI](#cli)
8. [Demo](#demo)
9. [Database design](#database-design)
10. [Configuration](#configuration)
11. [Security](#security)
12. [Testing and quality](#testing-and-quality)
13. [Project structure](#project-structure)
14. [Limitations and roadmap](#limitations-and-roadmap)
15. [License](#license)

## Objectives

- **Make pipelines reviewable.** Pipelines are declarative files, validated before they
  run and versioned with a content hash on every run.
- **Make data problems visible:**
  - type conversions that fail are counted;
  - bad rows are kept, together with the reason they were rejected;
  - every run produces a report a human can read.
- **Load safely:**
  - transactional writes;
  - idempotent upserts;
  - a quality gate that stops bad data *before* it reaches the warehouse.
- **Support both styles of data engineering:** row-level ETL in pandas and set-based ELT
  in SQL.

## Features

- **Ingestion** from CSV (read as text, so types are explicit), JSON or JSON Lines,
  Parquet, and PostgreSQL tables.
- **12 cleaning and transformation steps:** rename, select, drop, trim, case, replace
  values, type casting with coercion counts, fill or drop nulls, de-duplication, SQL
  filters and SQL-derived columns.
- **ELT models:** raw sources are staged in DuckDB and SQL models are materialised in
  order, in the style of dbt.
- **Data validation with 7 check types:** `not_null`, `range`, `regex`, `allowed_values`,
  `unique`, `row_count` and `schema`.
  - Each check can have severity `error` or `warn`.
  - Row checks can **quarantine** failing rows to `rejected.csv`, tagged with the reasons.
- **Loading** to PostgreSQL with `replace`, `append` or `upsert` (key-based,
  `ON CONFLICT`), always in a single transaction. Parquet and CSV are also supported.
- **Run tracking** in PostgreSQL: status, failed stage, error, timings, row counts,
  per-step details and per-check results.
- **Data quality reports** in HTML and JSON, with a column profile of the output (nulls,
  distinct values, min/max/mean, top values).
- **Structured JSON logging**, with the run id on every line.
- **CLI:** `validate`, `run` (with `--dry-run` and `--continue-on-error`), `runs` and
  `show`.

## Architecture

```mermaid
flowchart LR
    YAML[pipeline.yml] --> L[Loader + Pydantic spec]
    L --> R[PipelineRunner]
    R --> E[Extract]
    E --> T{mode}
    T -->|etl| P[pandas steps]
    T -->|elt| D[DuckDB SQL models]
    P & D --> Q[Quality checks]
    Q -->|bad rows| REJ[(rejected.csv)]
    Q -->|gate passed| S[Load]
    S --> WH[(PostgreSQL warehouse)]
    R -.->|every step| TR[(PostgreSQL dataflow.*<br/>run tracking)]
    R -.-> REP[HTML / JSON report]
```

The run lifecycle, module responsibilities, design decisions and limitations are described
in [docs/architecture.md](docs/architecture.md).

## Technology stack

| Concern | Choice |
|---------|--------|
| Language | Python 3.12 |
| Transformations | pandas 3 (ETL), DuckDB 2 (SQL expressions and ELT models) |
| Database | PostgreSQL 17, SQLAlchemy 2.1 + psycopg 3, Alembic |
| Configuration | YAML + Pydantic v2 (pipelines), pydantic-settings (environment) |
| Reporting | Jinja2 (HTML), JSON |
| CLI | Typer |
| Quality | pytest, coverage, ruff, mypy (strict), pip-audit, pre-commit |
| Delivery | Docker (multi-stage, non-root), Docker Compose, GitHub Actions |

## Getting started

### Local setup

Prerequisites: Python 3.12+ and PostgreSQL 15+.

```bash
git clone https://github.com/fabnupi23/dataflow-engine.git
cd dataflow-engine
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

cp .env.example .env          # then set DATAFLOW_DATABASE_URL
alembic upgrade head          # creates the run-tracking schema "dataflow"

dataflow validate pipelines/*.yml
dataflow run pipelines/customers_etl.yml pipelines/orders_etl.yml pipelines/daily_sales_elt.yml
```

### Docker Compose

```bash
cp .env.example .env          # set POSTGRES_PASSWORD
docker compose up -d db
docker compose run --rm dataflow            # runs the three demo pipelines
docker compose run --rm dataflow runs       # run history
```

The warehouse is reachable from the host at `localhost:5433`.

## Writing a pipeline

```yaml
name: orders
mode: etl
source:
  type: csv
  path: ../data/samples/orders.csv
steps:
  - op: strip_whitespace
  - op: cast
    columns: {order_date: date, quantity: int, unit_price: float}
  - op: drop_duplicates
    columns: [order_id]
  - op: derive
    columns: {total: round(quantity * unit_price, 2)}
quality:
  - {type: range, column: quantity, min: 1, quarantine: true}   # set bad rows aside
  - {type: unique, columns: [order_id]}                         # or block the whole load
sink:
  type: postgres
  table: orders
  mode: upsert
  key: [order_id]
```

Every source, step, check and sink is documented in
[docs/pipeline-reference.md](docs/pipeline-reference.md). The three bundled pipelines in
[`pipelines/`](pipelines) are complete examples.

## CLI

| Command | Description |
|---------|-------------|
| `dataflow validate FILE...` | Parses and validates pipeline files. Exit code 2 on any error. |
| `dataflow run FILE... [--dry-run] [--continue-on-error]` | Runs pipelines in order. By default it stops at the first failure. Exit code 1 if any run failed. |
| `dataflow runs [--pipeline NAME] [--limit N]` | Recent runs, with row counts and durations |
| `dataflow show RUN_ID` | Steps and checks of one run. A prefix of 6 or more characters is enough. |
| `dataflow version` | Prints the version |

## Demo

The output below was recorded from a real run of the bundled pipelines on the deliberately
messy sample data in [`data/samples/`](data/samples). The data is generated
deterministically by `scripts/generate_sample_data.py`.

```text
$ dataflow run pipelines/customers_etl.yml pipelines/orders_etl.yml pipelines/daily_sales_elt.yml
SUCCEEDED customers  run 64b5adb1-8518-43e2-8db3-a25b66814f9f
          extracted 310, rejected 12, loaded 288
SUCCEEDED orders  run 0288afcc-ba66-4d36-8e24-e4c923fe1b80
          extracted 2040, rejected 85, loaded 1915
SUCCEEDED daily_sales  run 69a97a1f-b8f3-451b-9713-a0c14fe2a482
          extracted 2203, rejected 0, loaded 607

$ dataflow show 0288afcc
Run 0288afcc-ba66-4d36-8e24-e4c923fe1b80  orders  succeeded

Steps:
   1. ok   extract   source (csv)                       - -> 2040         2 ms
   2. ok   transform strip_whitespace                2040 -> 2040         5 ms
   3. ok   transform normalize_case                  2040 -> 2040         0 ms
   4. ok   transform cast                            2040 -> 2040         4 ms
   5. ok   transform fill_null                       2040 -> 2040         0 ms
   6. ok   transform drop_duplicates                 2040 -> 2000         0 ms
   7. ok   transform derive                          2000 -> 2000         4 ms
   8. ok   quality   9 checks                        2000 -> 1915         4 ms
   9. ok   load      postgres sink                   1915 -> 1915       227 ms

Quality checks:
  quarantined  error not_null:order_date                  failed rows: 19
  quarantined  error not_null:quantity                    failed rows: 32
  quarantined  error range:quantity                       failed rows: 20
  quarantined  error allowed_values:status                failed rows: 14
  passed       error unique:order_id                      failed rows: 0
  ...
```

What happened to the data:

- **Orders:**
  - 40 rows re-delivered by a retried export were de-duplicated.
  - 85 rows were quarantined to `rejected.csv` with the reason for each one: impossible
    dates such as `2026-02-30`, quantities such as `two` or `-3`, and unknown statuses
    such as `lost_in_transit`.
  - The remaining 1,915 orders were upserted, so re-running the pipeline still leaves
    1,915 rows.
- **Customers:** country names were mapped to ISO codes, and corrected re-deliveries
  replaced older records.
- **Sales mart:** the ELT pipeline joins both tables and aggregates the mart:

```text
 order_date | country | orders | units | revenue | avg_order_value
------------+---------+--------+-------+---------+-----------------
 2026-01-01 | AR      |      2 |     8 | 1040.76 |          520.38
 2026-01-01 | CO      |      2 |     5 |  530.58 |          265.29
 2026-01-01 | ES      |      3 |     8 | 1739.58 |          579.86
```

## Database design

- **`warehouse`** schema: created by the pipelines (`customers`, `orders`, `daily_sales`).
- **`dataflow`** schema: run tracking, managed by Alembic.

```mermaid
erDiagram
    pipeline_runs ||--o{ step_runs : has
    pipeline_runs ||--o{ quality_results : has
    pipeline_runs {
        uuid id PK
        varchar pipeline
        enum status
        varchar failed_stage
        int rows_extracted
        int rows_rejected
        int rows_loaded
        int duration_ms
        char64 pipeline_sha256
    }
    step_runs {
        uuid run_id FK
        int ordinal
        varchar stage
        int rows_in
        int rows_out
        int duration_ms
        json details
    }
    quality_results {
        uuid run_id FK
        varchar name
        varchar severity
        bool passed
        int failed_rows
        varchar action
    }
```

## Configuration

All settings are environment variables with the prefix `DATAFLOW_`. See
[.env.example](.env.example).

| Variable | Default | Purpose |
|----------|---------|---------|
| `DATAFLOW_DATABASE_URL` | — | PostgreSQL URL with the `postgresql+psycopg://` driver. Holds both run tracking and the warehouse. |
| `DATAFLOW_WAREHOUSE_SCHEMA` | `warehouse` | Default schema for PostgreSQL sources and sinks |
| `DATAFLOW_OUTPUT_DIR` / `DATAFLOW_REPORTS_DIR` | `output` / `reports` | Where quarantine files and reports go, one folder per run |
| `DATAFLOW_LOAD_CHUNK_SIZE` | `1000` | Rows per INSERT batch (also capped by PostgreSQL's parameter limit) |
| `DATAFLOW_LOG_LEVEL` / `DATAFLOW_LOG_JSON` | `INFO` / `true` | Logging |

## Security

The main controls:

- SQL identifiers from pipeline files and data headers are validated and quoted;
- data reaches the database only through bound parameters;
- pipeline SQL runs in a **DuckDB sandbox with file and network access disabled and
  locked**;
- YAML is loaded with `safe_load`;
- load errors never echo row values;
- HTML reports are autoescaped;
- loads are transactional;
- the container runs as a non-root user;
- `pip-audit` runs in CI.

The trust model and the full list of controls are in [docs/security.md](docs/security.md).

## Testing and quality

```bash
pytest                       # needs DATAFLOW_TEST_DATABASE_URL (database name must end in "_test")
ruff check . && ruff format --check .
mypy src tests
pip-audit
```

- **129 tests pass, with 99.45% line and branch coverage** (the CI gate is 90%).
- Unit tests cover:
  - specification validation;
  - every transformation step, including the cast edge cases;
  - the DuckDB sandbox (file access is blocked);
  - every quality check, including quarantine semantics;
  - file sources and sinks;
  - profiling;
  - HTML escaping in reports.
- Integration tests run against a real PostgreSQL database. They cover:
  - every load mode: upsert merge, duplicate keys, rollback on failure;
  - the bundled pipelines end to end, with row counts and a revenue reconciliation between
    the mart and its source;
  - idempotent re-runs;
  - dry runs;
  - quality-gate, extract, transform and unexpected failures;
  - run-history queries;
  - the CLI.
- CI also:
  - checks that the sample data regenerates byte for byte;
  - validates the bundled pipelines;
  - runs a **Docker smoke test**: it builds the image, runs the three pipelines in the
    container against PostgreSQL, checks warehouse counts, the revenue reconciliation, an
    idempotent re-run, the generated reports and the non-root user.

## Project structure

```text
src/dataflow/
├── core/           # settings, identifiers, errors, logging, Dataset + DuckDB sandbox
├── pipeline/       # spec (Pydantic), loader, runner
├── io/             # sources and sinks
├── steps/          # ETL steps (pandas) and ELT models (DuckDB)
├── quality/        # checks, quarantine and gate
├── reporting/      # profiling, HTML/JSON report (Jinja2 template)
├── tracking/       # run-tracking models and tracker
└── cli.py          # dataflow validate | run | runs | show
pipelines/          # demo pipelines (customers, orders, daily_sales)
data/samples/       # generated messy sample data
migrations/         # Alembic (schema "dataflow")
scripts/            # sample data generator
tests/              # unit/ and integration/
docs/               # architecture, pipeline reference, security
```

## Limitations and roadmap

**Current limitations:**

- **Single-process, in-memory runs.** Each pipeline's data must fit in RAM.
- **No built-in scheduler.** Trigger runs with cron, CI or an orchestrator.
- **Sources are read in full on every run.**
- **Warehouse table schemas come from the data.** Changing a column type requires
  `replace` or a manual migration.

**Roadmap:**

- incremental extraction with watermarks;
- chunked processing for large files;
- referential checks across tables;
- a pipeline dependency graph, so `run` orders pipelines automatically;
- an Airflow/Dagster operator;
- a small web UI for run history.

## License

[MIT](LICENSE) © 2026 Fabián Núñez
