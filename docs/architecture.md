# Architecture

DataFlow Engine is a Python library with a CLI. It turns a declarative pipeline file into a
tracked run:

```mermaid
flowchart LR
    YAML[pipeline.yml] --> L[Loader<br/>YAML + Pydantic spec]
    L --> R[PipelineRunner]
    R --> E[Extract<br/>CSV · JSON · Parquet · PostgreSQL]
    E --> T{mode}
    T -->|etl| P[pandas steps<br/>+ DuckDB expressions]
    T -->|elt| D[DuckDB sandbox<br/>raw tables → SQL models]
    P & D --> Q[Quality engine<br/>quarantine · gate]
    Q -->|rejected rows| REJ[(rejected.csv)]
    Q -->|gate passed| S[Load<br/>PostgreSQL · Parquet · CSV]
    R -.->|every step| TR[(PostgreSQL<br/>schema dataflow)]
    R -.-> REP[Report<br/>HTML + JSON]
    S --> WH[(PostgreSQL<br/>schema warehouse)]
```

## Run lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant CLI
    participant R as PipelineRunner
    participant T as RunTracker (dataflow.*)
    participant W as Warehouse
    CLI->>R: run(pipeline)
    R->>T: start → pipeline_runs (status running)
    loop every source, step / model, quality, load
        R->>R: execute (timed)
        R->>T: step_runs row (rows in/out, duration, details, error)
    end
    R->>T: quality_results (one row per check)
    alt a check with severity "error" failed
        R-->>R: QualityGateError (nothing loaded)
    else
        R->>W: load in one transaction
    end
    R->>R: profile output, write report.html + report.json
    R->>T: finish (succeeded / failed, failed stage, row counts, report path)
    R-->>CLI: RunResult
```

- **Progress is committed as it happens.** Each tracking write uses its own short
  transaction. A run that crashes therefore keeps the steps it completed, and the step that
  failed is recorded together with its error.
- **Failure handling:**
  - Expected failures (`DataFlowError` subclasses) mark the run as `failed`, recording the
    stage: `extract`, `transform`, `quality` or `load`.
  - Unexpected exceptions do the same. Their traceback is also logged.
  - A report is written in every case. If even the report cannot be written (for example,
    the disk is full), the run is still closed in the tracking tables.
- **Every log line carries the run id** (`run_id` contextvar, JSON logs).

## Module layout

| Package | Responsibility |
|---------|----------------|
| `pipeline/spec.py` | Typed pipeline model: discriminated unions for sources, steps, checks and sinks, with cross-field rules |
| `pipeline/loader.py` | File loading (size limit, UTF-8, `yaml.safe_load`), readable errors, SHA-256 of the file |
| `pipeline/runner.py` | Orchestration, timing, failure handling, report assembly |
| `io/sources.py`, `io/sinks.py` | Extract and load; PostgreSQL upsert via staging table |
| `steps/etl.py` | One pure function per ETL step: `Dataset` in, `StepOutcome` out |
| `steps/elt.py` | DuckDB staging, model materialisation, reading the result back |
| `quality/checks.py` | Check evaluation, quarantine, gate decision |
| `reporting/` | Column profiling; Jinja2 HTML report (autoescaped) and JSON |
| `tracking/` | SQLAlchemy models (`dataflow` schema) and the `RunTracker` |
| `core/` | Settings, identifiers, errors, logging, `Dataset`, DuckDB sandbox |

## Key design decisions

- **Declarative pipelines.**
  - Pipelines are data, not code. They can be reviewed, validated in CI
    (`dataflow validate`) and hashed (the SHA-256 is stored with every run).
  - Every step is a small, pure function, which keeps them easy to test one by one.
- **ETL and ELT in one engine.**
  - **ETL** suits row-level cleaning of a single file: pandas steps, with SQL expressions
    where SQL is clearer.
  - **ELT** suits joins and aggregations across tables: raw data goes into DuckDB, and SQL
    models are materialised in order, in the style of dbt.
  - Both modes share extract, quality, load, tracking and reporting.
- **`Dataset` carries the logical types.**
  - pandas has no date-only dtype that survives a DuckDB round trip.
  - The engine therefore keeps calendar dates as `datetime64` and records which columns
    hold dates.
  - Sinks write those columns as `DATE`, and PostgreSQL and Parquet sources restore the
    information.
- **Text-first CSV reading.**
  - CSV columns start as text, and every type conversion is an explicit `cast`.
  - Values that fail to convert become null and are *counted*, so problems are visible
    and not silently coerced.
  - Quality checks then decide whether those nulls are acceptable.
- **Quarantine rather than all-or-nothing.**
  - Bad *rows* can be set aside, with their reasons, while the good rows load.
  - Bad *datasets* (duplicate keys, a wrong schema, too few rows) block the load entirely.
- **Idempotent loads.**
  - `upsert` uses a unique key, a staging table and `ON CONFLICT`. `replace` is
    transactional.
  - Re-running a pipeline after a failure is safe.
- **The tracking schema is migrated by Alembic; warehouse tables are not.**
  - Warehouse tables are created by pipelines, and `migrations/env.py` only manages the
    `dataflow` schema.
  - Migrations pin `search_path` to `public`. With the default `"$user", public`, a database
    role named `dataflow` would otherwise make the tracking schema the connection's default
    one, and autogenerate would reflect it without its name.

## Tracking schema

```mermaid
erDiagram
    pipeline_runs ||--o{ step_runs : has
    pipeline_runs ||--o{ quality_results : has
    pipeline_runs {
        uuid id PK
        varchar pipeline
        enum status "running | succeeded | failed"
        bool dry_run
        char64 pipeline_sha256
        timestamptz started_at
        int duration_ms
        int rows_extracted
        int rows_rejected
        int rows_loaded
        varchar failed_stage
        text error
        text report_path
    }
    step_runs {
        int id PK
        uuid run_id FK
        int ordinal
        varchar stage
        varchar name
        bool succeeded
        int rows_in
        int rows_out
        int duration_ms
        json details
    }
    quality_results {
        int id PK
        uuid run_id FK
        varchar name
        varchar check_type
        varchar severity
        bool passed
        int failed_rows
        varchar action "none | quarantined | warned | failed"
        json details
    }
```

These tables answer the usual operational questions with plain SQL. For example, the
pipelines that failed this week, and at which stage:

```sql
SELECT pipeline, failed_stage, count(*)
FROM dataflow.pipeline_runs
WHERE status = 'failed' AND started_at > now() - interval '7 days'
GROUP BY 1, 2;
```

## Demo data flow

```mermaid
flowchart LR
    C[customers.jsonl<br/>310 records] -->|customers_etl| WC[(warehouse.customers<br/>288)]
    O[orders.csv<br/>2,040 rows] -->|orders_etl, upsert| WO[(warehouse.orders<br/>1,915)]
    WC & WO -->|daily_sales_elt| WS[(warehouse.daily_sales<br/>607)]
```

What happens in each pipeline:

- **customers:**
  - 10 corrected re-deliveries are de-duplicated, keeping the last version.
  - 12 records with an invalid e-mail are quarantined.
- **orders:**
  - 40 re-delivered rows are de-duplicated.
  - 85 rows are quarantined: missing or impossible dates, missing, non-numeric or negative
    quantities, and unknown statuses.
- **daily_sales:**
  - It uses a LEFT JOIN, so orders from the quarantined customers are kept under
    `country = 'UNKNOWN'` and their revenue is not dropped silently.
  - The tests and the CI check that the mart's total revenue equals the revenue of the
    completed orders.

## Limitations

- **Single process, in memory.**
  - Each pipeline's data must fit in RAM. This is fine for millions of rows on a laptop,
    but it is not a distributed engine.
  - Very large inputs would need chunked extraction, or pushing more work down to DuckDB.
- **No scheduler.** Runs are started by the CLI, so use cron, a CI schedule or an
  orchestrator such as Airflow or Dagster to trigger them.
- **Full reads.** Sources are read in full on every run. Incremental extraction with a
  watermark is on the roadmap.
- **Generated warehouse tables.**
  - Table schemas come from the data. Changing a column's type later requires `replace`,
    or a manual migration.
  - Upsert tables get a unique key, but no other constraints or indexes.
