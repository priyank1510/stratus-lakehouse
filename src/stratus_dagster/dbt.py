"""dbt integration.

``dbt_assets`` needs a compiled manifest at import time. Rather than fail the
code location when someone checks out the repo and has not run ``dbt parse``
yet, the manifest is built on demand in development and consumed as a build
artifact in CI and production (``DAGSTER_DBT_PARSE_PROJECT_ON_LOAD``).
"""

import os
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from stratus.config import get_settings

_settings = get_settings()

dbt_project = DbtProject(
    project_dir=Path(_settings.dbt_project_dir),
    profiles_dir=Path(_settings.dbt_profiles_dir),
    target=_settings.environment if _settings.environment != "local" else "dev",
)

if os.getenv("DAGSTER_DBT_PARSE_PROJECT_ON_LOAD", "1") == "1":
    dbt_project.prepare_if_dev()


@dbt_assets(manifest=dbt_project.manifest_path)
def stratus_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource) -> Any:
    """Silver and gold models, materialised by dbt and tested in the same run."""
    yield from dbt.cli(["build"], context=context).stream()
