"""Dagster code location for the Stratus lakehouse."""

from dagster import Definitions

from stratus.logging import configure_logging
from stratus_dagster.assets import bronze_registration, bronze_trips, trip_contract
from stratus_dagster.resources import build_resources
from stratus_dagster.schedules import (
    backfill_watchdog,
    elt_job,
    gold_job,
    gold_refresh_schedule,
    monthly_elt_schedule,
)

configure_logging()

_assets: list[object] = [bronze_trips, bronze_registration]

try:  # dbt assets need a compiled manifest; degrade gracefully without one
    from stratus_dagster.dbt import stratus_dbt_assets

    _assets.append(stratus_dbt_assets)
except Exception:  # pragma: no cover - manifest not built yet
    stratus_dbt_assets = None  # type: ignore[assignment]

defs = Definitions(
    assets=_assets,
    asset_checks=[trip_contract],
    jobs=[elt_job, gold_job],
    schedules=[monthly_elt_schedule, gold_refresh_schedule, backfill_watchdog],
    resources=build_resources(),
)

__all__ = ["defs"]
