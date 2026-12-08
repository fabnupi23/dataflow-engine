# Contributing

## Development setup

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pre-commit install
cp .env.example .env
alembic upgrade head
```

The tests need a PostgreSQL database whose name ends in `_test`, set in
`DATAFLOW_TEST_DATABASE_URL`. The suite drops and recreates the tracking schema and the
`warehouse` schema, so it refuses to run against any other database.

## Before opening a pull request

```bash
ruff check . && ruff format --check .
mypy src tests
pytest                      # coverage must stay at or above 90%
pip-audit
dataflow validate pipelines/*.yml
```

- **Tests:** add or update tests for every behaviour change.
- **New steps or checks:**
  - add the model to `pipeline/spec.py`;
  - add the implementation to `steps/etl.py` or `quality/checks.py`;
  - add a row to `docs/pipeline-reference.md`.
- **Tracking models:** if you change them, add a migration with
  `alembic revision --autogenerate -m "..."`, then review it.
- **Sample data:** if you change the generator, regenerate the data with
  `python scripts/generate_sample_data.py` and commit the result. CI checks that it is
  reproducible.
- **Commits:** use [Conventional Commits](https://www.conventionalcommits.org/).
- **Never commit** `.env`, `output/` or `reports/`.
