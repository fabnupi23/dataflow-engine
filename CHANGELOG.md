# Changelog

All notable changes to this project are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-08

### Added

- **Declarative pipelines** in YAML, validated with Pydantic, with ETL and ELT modes.
- **Sources:** CSV, JSON / JSON Lines, Parquet and PostgreSQL.
- **ETL steps (12):** rename, select, drop_columns, strip_whitespace, normalize_case,
  replace_values, cast, fill_null, drop_null, drop_duplicates, filter and derive.
- **ELT:** DuckDB staging and SQL models, run in a sandbox without file or network access.
- **Quality checks:** not_null, range, regex, allowed_values, unique, row_count and
  schema.
  - Each check has severity `error` or `warn`.
  - Row checks can quarantine failing rows.
- **Sinks:**
  - PostgreSQL in `replace`, `append` or `upsert` mode, always transactional;
  - Parquet and CSV files.
- **Run tracking** in PostgreSQL (schema `dataflow`, managed by Alembic).
- **Reports:** HTML and JSON data quality reports, with an output profile.
- **CLI:** `validate`, `run`, `runs`, `show` and `version`.
- **Demo:** deterministic messy sample data, and three demo pipelines.
- **Packaging and CI:**
  - a Docker image and a Docker Compose stack;
  - a GitHub Actions pipeline with lint, type checks, audit, tests and a Docker smoke
    test.
