# Architecture

## Data flow

```
NYC TLC CDN
    │  monthly parquet, published ~2 months in arrears, silently corrected
    ▼
┌───────────────────────────────────────────────────────────────────────┐
│ BRONZE — immutable landing                                            │
│   {lake}/bronze/yellow/month=YYYY-MM/data.parquet                     │
│   atomic writes · idempotent · payload verified as parquet            │
└───────────────────────────────────────────────────────────────────────┘
    │  pandera contract (blocking Dagster asset check)
    │  quarantine rate > 2% ⇒ run fails
    ▼
┌───────────────────────────────────────────────────────────────────────┐
│ SILVER — stg_yellow_trips, stg_taxi_zones                             │
│   renamed · typed · derived measures · is_valid_trip flag             │
│   NOT filtered — the verdict travels with the row                     │
└───────────────────────────────────────────────────────────────────────┘
    │
    ▼
┌───────────────────────────────────────────────────────────────────────┐
│ GOLD — dim_zone, fct_trips, agg_*                                     │
│   incremental delete+insert by month · reconciliation tests           │
│   agg_data_quality_by_month exposes the pipeline's own health         │
└───────────────────────────────────────────────────────────────────────┘
```

## Layer responsibilities

| Layer | Owns | Explicitly does not own |
|---|---|---|
| Bronze | Durable, verbatim capture of the source | Any interpretation of the data |
| Silver | Naming, types, derived measures, a validity verdict | Deciding what to exclude |
| Gold | Business grain, exclusion policy, aggregates | Re-reading or re-parsing the lake |

The boundary that earns its keep is **silver not filtering**. Pushing the
exclusion decision into gold keeps the rejection rate observable, keeps silver a
faithful projection of the source, and means a change in business tolerance is a
one-line change in one mart rather than a reprocessing of history.

## Idempotency

Three independent mechanisms, because a pipeline is only as re-runnable as its
weakest stage:

1. **Ingestion** — an existing partition is skipped; writes are atomic, so a
   killed task leaves either nothing or a complete file.
2. **Registration** — the bronze view is `CREATE OR REPLACE` over a glob, so a
   newly landed month is visible with no DDL change.
3. **`fct_trips`** — `delete+insert` on `partition_month`. Re-running any
   partition deletes the affected months and re-inserts them, which is correct
   even when a republished file *removes* trips. An append would double-count;
   a merge on the surrogate key would leave orphans behind.

CI asserts this empirically: `dbt build` runs twice and the fact row count must
be identical.

## Scaling path

The design deliberately keeps the engine swappable, because the shape of the
work does not change when the volume does.

| Dimension | Today | Next step | Why nothing else changes |
|---|---|---|---|
| Storage | Local directory | `s3://` | `fsspec` URI only |
| Query engine | DuckDB | Snowflake / BigQuery / Databricks | dbt adapter swap; models are ANSI-leaning SQL with the dialect-specific parts isolated in macros |
| Compute | Single process | Dagster on Kubernetes | Assets are already partitioned and stateless |
| Catalog | DuckDB views | Iceberg or Delta | Bronze is already Hive-partitioned Parquet |

DuckDB handles a decade of this dataset on a laptop. The point of the boundary
is that the day it stops being enough, the migration is a profile change, not a
rewrite. See [ADR 0001](adr/0001-duckdb-as-the-query-engine.md).

## Failure handling

| Failure | Detection | Behaviour |
|---|---|---|
| Month not published | HTTP 404 | Terminal; no retry, clear error |
| CDN flake | Transport error / 5xx | Exponential backoff, 5 attempts |
| Error page under HTTP 200 | Parquet metadata parse | Rejected; nothing written |
| Crash mid-write | — | Temporary key discarded; destination untouched |
| Upstream schema drift | pandera contract | Quarantine, then fail above threshold |
| Join fan-out in gold | Revenue reconciliation test | `dbt build` fails |
| Quality regression | Rejection-rate test | `dbt build` fails above 5% |

## Observability

- **Structured logs.** JSON by default, with `dataset`, `partition` and `uri`
  bound to every ingestion event, so a month is greppable across a whole run.
- **Asset metadata.** Row counts, bytes written and the contract report are
  attached to each materialisation and plotted over time by Dagster — a row
  count that halves is visible before anyone opens a dashboard.
- **A quality mart.** `agg_data_quality_by_month` makes pipeline health a
  first-class table rather than something buried in logs.

## What is deliberately out of scope

- **Streaming.** The source publishes monthly. A streaming pipeline here would
  be architecture theatre.
- **A BI layer.** The gold marts are shaped for BI, but choosing the tool is a
  separate decision with separate constraints.
- **PII handling.** The TLC feed is pre-aggregated to zones and carries no rider
  identifiers, so there is nothing to mask. A feed that did would need masking
  policies at the silver boundary.
