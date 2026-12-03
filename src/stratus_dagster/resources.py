"""Dagster resources.

Resources are the only place the pipeline reaches outside its own process, which
keeps assets pure enough to unit-test with in-memory doubles.
"""

from pathlib import Path

from dagster import ConfigurableResource
from dagster_dbt import DbtCliResource
from dagster_duckdb import DuckDBResource

from stratus.config import Settings, get_settings
from stratus.io.storage import LakeStorage


class LakeResource(ConfigurableResource):  # type: ignore[misc]
    """Object-store handle for the bronze layer."""

    root: str

    def storage(self) -> LakeStorage:
        return LakeStorage(self.root)


def dbt_manifest_path(settings: Settings | None = None) -> Path:
    settings = settings or get_settings()
    return Path(settings.dbt_project_dir) / "target" / "manifest.json"


def build_resources(settings: Settings | None = None) -> dict[str, object]:
    settings = settings or get_settings()
    return {
        "lake": LakeResource(root=settings.lake_root),
        "duckdb": DuckDBResource(database=settings.warehouse_path),
        "dbt": DbtCliResource(
            project_dir=settings.dbt_project_dir,
            profiles_dir=settings.dbt_profiles_dir,
            target=settings.environment if settings.environment != "local" else "dev",
        ),
    }
