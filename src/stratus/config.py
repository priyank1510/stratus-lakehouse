"""Typed runtime configuration.

Every knob is environment-driven so the same image runs unchanged in local,
CI and cloud deployments. Nothing here reads a secret from disk.
"""

from __future__ import annotations

from datetime import date
from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]

#: First partition the upstream publisher exposes in the current schema.
FIRST_AVAILABLE_PARTITION = "2022-01-01"


class Settings(BaseSettings):
    """Runtime settings for the Stratus lakehouse."""

    model_config = SettingsConfigDict(
        env_prefix="STRATUS_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: str = Field(default="local", description="local | ci | staging | prod")

    # --- storage -----------------------------------------------------------
    lake_root: str = Field(
        default=str(PROJECT_ROOT / "data" / "lake"),
        description="Root URI of the object store. Local path or s3://bucket/prefix.",
    )
    warehouse_path: str = Field(
        default=str(PROJECT_ROOT / "data" / "warehouse" / "stratus.duckdb"),
        description="DuckDB database file backing the serving layer.",
    )

    # --- source ------------------------------------------------------------
    source_base_url: str = Field(
        default="https://d37ci6vzurychx.cloudfront.net/trip-data",
        description="Base URL of the NYC TLC trip-record parquet distribution.",
    )
    request_timeout_seconds: float = 120.0
    max_download_retries: int = 5

    # --- behaviour ---------------------------------------------------------
    start_partition: str = FIRST_AVAILABLE_PARTITION
    dbt_project_dir: str = Field(default=str(PROJECT_ROOT / "dbt"))
    dbt_profiles_dir: str = Field(default=str(PROJECT_ROOT / "dbt"))
    log_level: str = "INFO"

    @field_validator("start_partition")
    @classmethod
    def _validate_partition(cls, value: str) -> str:
        date.fromisoformat(value)  # raises on malformed input
        return value

    @property
    def is_remote_lake(self) -> bool:
        return "://" in self.lake_root and not self.lake_root.startswith("file://")

    def bronze_uri(self, dataset: str, partition: str) -> str:
        """Hive-style partition URI, e.g. ``.../bronze/yellow/month=2024-03/data.parquet``."""
        month = partition[:7]
        return f"{self.lake_root.rstrip('/')}/bronze/{dataset}/month={month}/data.parquet"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
