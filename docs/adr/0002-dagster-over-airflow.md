# ADR 0002 — Dagster over Airflow

**Status:** Accepted
**Date:** 2025-11-18

## Context

The pipeline needs scheduling, monthly partitioning, backfills, dbt integration
and a place to attach data-quality results. Airflow is the incumbent in most
organisations; Dagster and Prefect are the main alternatives.

## Decision

Use Dagster, modelling the pipeline as a partitioned **asset graph** rather than
a task DAG.

## Rationale

**The unit of work here is a table, not a task.** The question an operator asks
is "is March 2024 up to date?", not "did task 7 succeed?". Dagster answers that
directly: every asset has a materialisation history per partition, so a stale
month is visible without reading a single log line.

**Backfills are first-class.** `MonthlyPartitionsDefinition` makes a two-year
backfill a selection in the UI with per-partition retries. In Airflow the same
thing means `catchup`, execution-date semantics and a lot of care about
idempotency that the framework does not help you with.

**Data quality has somewhere to live.** `AssetCheckResult` attaches the contract
report to the asset itself, with blocking semantics, so a failed contract stops
downstream materialisation by construction. In Airflow this is a convention
you have to build and then defend in code review.

**dbt integration is structural.** `dagster-dbt` expands the dbt manifest into
individual assets, so the lineage graph spans ingestion and transformation
rather than collapsing dbt into one opaque `BashOperator`.

## Consequences

**Good.** Partition-aware retries and backfills. Lineage across Python and dbt.
Asset metadata plotted over time, so row-count anomalies surface early. Local
development is `dagster dev` with no scheduler, webserver and database to stand
up first.

**Bad.** Smaller ecosystem than Airflow and a smaller hiring pool. The asset
model takes some unlearning for engineers fluent in task DAGs.

**Mitigation that matters more than either.** Every asset is a thin wrapper over
a plain function in `stratus` that imports nothing from Dagster. The CLI drives
the same functions. If this decision is reversed, the orchestrator is replaced
and the business logic is not — which is the only property that makes an
orchestration choice safe to get wrong.
