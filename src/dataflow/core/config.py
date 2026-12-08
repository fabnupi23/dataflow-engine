"""Settings, read from environment variables prefixed with ``DATAFLOW_``."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from dataflow.core.identifiers import validate_identifier


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="DATAFLOW_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    environment: Literal["development", "test", "production"] = "development"
    # Holds the run-tracking tables (schema "dataflow") and the loaded data.
    database_url: str = Field(min_length=1)
    # Default PostgreSQL schema for sinks that do not name one.
    warehouse_schema: str = "warehouse"
    # Quarantined (rejected) rows are written here, one folder per run.
    output_dir: Path = Path("output")
    # Data quality reports (HTML + JSON), one folder per run.
    reports_dir: Path = Path("reports")
    # Rows inserted per INSERT batch when loading PostgreSQL.
    load_chunk_size: int = Field(default=1000, ge=1, le=50_000)
    log_level: str = "INFO"
    log_json: bool = True

    @field_validator("database_url")
    @classmethod
    def _require_psycopg(cls, value: str) -> str:
        if not value.startswith("postgresql+psycopg://"):
            raise ValueError("database_url must use the postgresql+psycopg:// driver")
        return value

    @field_validator("warehouse_schema")
    @classmethod
    def _valid_schema(cls, value: str) -> str:
        return validate_identifier(value, "warehouse_schema")


@lru_cache
def get_settings() -> Settings:
    return Settings()
