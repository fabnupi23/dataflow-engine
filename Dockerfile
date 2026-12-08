# syntax=docker/dockerfile:1

# ---------- build stage: install the package into a virtualenv ----------
FROM python:3.12-slim AS builder
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --upgrade pip && pip install .

# ---------- runtime stage: the `dataflow` CLI, non-root ----------
FROM python:3.12-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    DATAFLOW_ENVIRONMENT=production \
    DATAFLOW_OUTPUT_DIR=/app/output \
    DATAFLOW_REPORTS_DIR=/app/reports
RUN groupadd --system app && useradd --system --gid app --home-dir /app --no-create-home app
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY alembic.ini ./
COPY migrations ./migrations
COPY pipelines ./pipelines
COPY data/samples ./data/samples
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 0755 /usr/local/bin/entrypoint.sh \
    && mkdir -p /app/output /app/reports && chown app:app /app/output /app/reports
USER app
VOLUME ["/app/output", "/app/reports"]
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
# Default job: the bundled demo pipelines, in dependency order.
CMD ["run", "pipelines/customers_etl.yml", "pipelines/orders_etl.yml", "pipelines/daily_sales_elt.yml"]
