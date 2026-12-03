"""Asset graph.

The graph is deliberately thin. Each asset delegates to a plain function in
``stratus`` that knows nothing about Dagster, so the business logic is testable
without an orchestrator and portable if the orchestrator is ever replaced.

    bronze_trips (monthly partition)
        -> trip_contract        (asset check gate)
        -> bronze_registration  (DuckDB view over all partitions)
        -> dbt models           (silver + gold, medallion layers)
"""

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetKey,
    Backoff,
    MetadataValue,
    MonthlyPartitionsDefinition,
    Output,
    RetryPolicy,
    asset,
    asset_check,
)

from stratus.config import FIRST_AVAILABLE_PARTITION, get_settings
from stratus.contracts import ContractViolationError, validate_trips
from stratus.ingest import ingest_partition
from stratus.warehouse import register_bronze_source
from stratus_dagster.resources import LakeResource

DATASET = "yellow"

monthly_partitions = MonthlyPartitionsDefinition(start_date=FIRST_AVAILABLE_PARTITION)

#: The upstream CDN rate-limits aggressive backfills; back off rather than fail.
INGEST_RETRY = RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL)


@asset(
    partitions_def=monthly_partitions,
    group_name="bronze",
    compute_kind="python",
    retry_policy=INGEST_RETRY,
    description="Raw NYC TLC yellow-taxi trip records, one Parquet file per month.",
)
def bronze_trips(context: AssetExecutionContext, lake: LakeResource) -> Output[str]:
    """Land one monthly partition of raw trip records in the lake."""
    settings = get_settings()
    partition = context.partition_key
    result = ingest_partition(
        DATASET,
        partition,
        settings=settings,
        storage=lake.storage(),
    )
    context.log.info("ingested %s rows for %s", result.rows, partition[:7])
    return Output(
        result.uri,
        metadata={
            "rows": MetadataValue.int(result.rows),
            "bytes": MetadataValue.int(result.bytes_written),
            "uri": MetadataValue.path(result.uri),
            "skipped": MetadataValue.bool(result.skipped),
        },
    )


@asset_check(
    asset=bronze_trips,
    description="Enforce the trip-record data contract before anything downstream reads it.",
    blocking=True,
)
def trip_contract(context: AssetCheckExecutionContext, lake: LakeResource) -> AssetCheckResult:
    """Validate a landed partition against the pandera contract."""
    import pandas as pd

    settings = get_settings()
    partition = context.op_execution_context.partition_key
    uri = settings.bronze_uri(DATASET, partition)
    storage = lake.storage()

    with storage.fs.open(uri, "rb") as handle:
        frame = pd.read_parquet(handle)

    try:
        _, quarantined, report = validate_trips(frame)
    except ContractViolationError as exc:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={"reason": MetadataValue.text(str(exc))},
        )

    return AssetCheckResult(
        passed=True,
        severity=AssetCheckSeverity.WARN,
        metadata={
            **{k: MetadataValue.text(str(v)) for k, v in report.as_metadata().items()},
            "quarantined": MetadataValue.int(len(quarantined)),
        },
    )


@asset(
    deps=[AssetKey("bronze_trips")],
    group_name="silver",
    compute_kind="duckdb",
    description="DuckDB view spanning every bronze partition; the dbt source.",
)
def bronze_registration(context: AssetExecutionContext) -> Output[int]:
    """Refresh the warehouse view that dbt reads as its source."""
    rows = register_bronze_source(DATASET, settings=get_settings())
    context.log.info("bronze view now spans %s rows", rows)
    return Output(
        rows,
        metadata={
            "rows_visible": MetadataValue.int(rows),
            "view": MetadataValue.text(f"bronze.{DATASET}_trips"),
        },
    )
