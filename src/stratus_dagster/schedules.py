"""Jobs, schedules and freshness sensors."""

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleDefinition,
    SkipReason,
    build_schedule_from_partitioned_job,
    define_asset_job,
    schedule,
)

from stratus_dagster.assets import monthly_partitions

#: Full refresh of the newest partition plus every downstream model.
elt_job = define_asset_job(
    name="monthly_elt",
    selection=AssetSelection.all(),
    partitions_def=monthly_partitions,
    description="Ingest the latest month, enforce the contract, rebuild silver and gold.",
)

#: The TLC publishes a month roughly two months in arrears, so the schedule
#: deliberately lags: firing on the first of the month would only ever produce
#: a 404 and a noisy failed run.
monthly_elt_schedule = build_schedule_from_partitioned_job(
    elt_job,
    name="monthly_elt_schedule",
    hour_of_day=6,
    minute_of_hour=30,
    default_status=DefaultScheduleStatus.STOPPED,
)

#: Gold-only refresh, for when a model changes but the lake has not.
gold_job = define_asset_job(
    name="gold_refresh",
    selection=AssetSelection.groups("gold"),
    description="Rebuild the serving marts without re-reading the lake.",
)

gold_refresh_schedule = ScheduleDefinition(
    job=gold_job,
    cron_schedule="0 7 * * *",
    name="gold_refresh_daily",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Daily rebuild of the serving marts.",
)


@schedule(
    cron_schedule="0 8 1 * *",
    job=elt_job,
    name="backfill_watchdog",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Re-attempt the partition two months back, which is when the TLC usually "
    "publishes revised files for an already-released month.",
)
def backfill_watchdog(context) -> RunRequest | SkipReason:  # type: ignore[no-untyped-def]
    keys = monthly_partitions.get_partition_keys()
    if len(keys) < 3:
        return SkipReason("not enough history to look two months back")
    target = keys[-3]
    context.log.info("re-attempting partition %s", target)
    return RunRequest(run_key=f"watchdog-{target}", partition_key=target)
