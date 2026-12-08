# Security

## Trust model

Pipeline files are **configuration written by the team that operates the engine**, in the
same way that dbt models or Airflow DAGs are. They are reviewed and versioned like code.

Uploaded or user-supplied data is untrusted. It is only ever handled as data: it is never
executed, and it is never interpolated into SQL.

## Controls

| Area | Control |
|------|---------|
| SQL identifiers | Table, schema and column names in pipeline files must match `^[A-Za-z_][A-Za-z0-9_]{0,62}$`. Names are also double-quoted when SQL is generated. Column names coming *from data* (CSV headers) are checked before loading, and the load is refused if one is invalid. |
| SQL values | Data reaches PostgreSQL only through bound parameters (pandas/SQLAlchemy) or `INSERT … SELECT` from a staging table. Never via string formatting. |
| Pipeline SQL | `filter`, `derive` and ELT models run in an **in-memory DuckDB with `enable_external_access = false`, locked with `lock_configuration = true`**. They can only see the DataFrames the engine registers, and cannot read or write files, reach the network, or turn the setting back on. Tests cover this. |
| YAML | `yaml.safe_load`, with no arbitrary object construction. Files are limited to 1 MB and must be UTF-8. Unknown keys are rejected. |
| Database errors | Load errors report only the first line of the database message. The SQL text and row values are never included. Tests cover this. |
| HTML reports | Jinja2 autoescaping is on. Values from the data, including check examples, are escaped. Tests cover this with script and `onerror` payloads. |
| Transactions | Every PostgreSQL load runs in a single transaction, so a failure leaves the target table unchanged. |
| Secrets | Configuration comes only from environment variables. `.env` is git-ignored, and `.env.example` holds placeholders. Docker Compose refuses to start without `POSTGRES_PASSWORD`. The ephemeral CI password is masked in the logs. |
| Containers | Multi-stage image, running as a non-root user (checked in CI). The compose database port is bound to `127.0.0.1` only. |
| Supply chain | `pip-audit` runs in CI and must report no known vulnerabilities. |

## Data in reports and quarantine files

- **Where data values appear.** Quality reports show up to five example values for each
  failed check, and the most frequent values of each text column. `rejected.csv` contains
  whole rows.
- **Treat them like the source data.** Keep `output/` and `reports/` on storage with the
  same access controls as the data itself. Both are git-ignored.
- **Personal data.** If a dataset holds personal data, drop or mask those columns early in
  the pipeline: `drop_columns`, or a `derive` that hashes them, such as
  `md5(email)`.

## Reporting a vulnerability

Please open a private security advisory on the GitHub repository rather than a public
issue.
