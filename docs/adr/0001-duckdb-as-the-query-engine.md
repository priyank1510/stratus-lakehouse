# ADR 0001 — DuckDB as the query engine

**Status:** Accepted
**Date:** 2025-11-14

## Context

The warehouse must serve the silver and gold layers over roughly 40 million rows
per year of Parquet, support dbt, and run in three places: a contributor's
laptop, a GitHub Actions runner, and a production deployment.

The candidates were a cloud warehouse (Snowflake or BigQuery), a Spark-based
lakehouse (Databricks), and an embedded engine (DuckDB).

## Decision

Use DuckDB, reading Parquet in place from the lake, with the warehouse file
holding only views and materialised marts.

## Rationale

**A cloud warehouse would make the project unrunnable.** Anyone cloning the repo
would need an account, a credential and a bill before seeing a single row. CI
would need a long-lived secret and would be flaky against a shared environment.
For a dataset this size, that is a lot of operational weight bought for nothing.

**Spark is the wrong shape.** The largest unit of work is one month — a few
hundred megabytes. Spark's overheads are justified by shuffle-heavy work across
a cluster; here they would pay for themselves never, while adding a JVM to every
contributor's setup.

**DuckDB matches the workload.** Columnar, vectorised, reads Hive-partitioned
Parquet natively, has `quantile_cont` and window functions the marts actually
use, and a mature dbt adapter. A decade of this dataset aggregates in seconds on
a laptop.

## Consequences

**Good.** `git clone && make demo` works offline. CI runs the real pipeline, not
a mock. No credentials in the repo. Zero infrastructure cost.

**Bad.** Single-node: concurrency is limited and there is no elastic scale-out.
No native time travel or multi-writer transactions.

**Mitigation.** The dialect-specific SQL is confined to macros, and the lake is
plain Hive-partitioned Parquet rather than a DuckDB-internal format. Migrating
to Snowflake or BigQuery is an adapter and profile change; the models, the tests
and the asset graph are untouched. We pay the migration cost if and when the
scale demands it, rather than paying it up front against a volume we do not have.
