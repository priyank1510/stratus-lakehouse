# Stratus — a production ELT lakehouse for NYC mobility data

[![ci](https://github.com/priyank1510/stratus-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/priyank1510/stratus-lakehouse/actions/workflows/ci.yml)
[![python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)](pyproject.toml)
[![license](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Stratus turns the NYC Taxi & Limousine Commission's public trip-record feed —
roughly **40 million rows a year**, republished and silently corrected months
after the fact — into a tested, documented, incrementally-maintained warehouse
that an analyst can query with confidence.

It is built the way a data platform is built on a team: partitioned and
idempotent ingestion, a data contract at the boundary, a medallion model layer in
dbt, reconciliation tests that would catch a silent join fan-out, and an asset
graph in Dagster that knows exactly which month needs rebuilding.

```
          ┌─────────────┐   contract    ┌──────────────┐    dbt     ┌──────────────┐
  TLC ───▶│   BRONZE    │──── gate ────▶│    SILVER    │───────────▶│     GOLD     │
   CDN    │  raw parquet│   (pandera)   │ typed, flagged│           │  marts + DQ  │
          │ month=YYYY-MM│              │   unfiltered  │           │  observability│
          └─────────────┘               └──────────────┘            └──────────────┘
                 ▲                              ▲                          ▲
                 └──────────── Dagster asset graph, monthly partitions ─────┘
```

---

## Why this exists

The NYC feed looks like a beginner dataset and behaves like a production one.
It has every failure mode that makes real pipelines hard:

| What the feed does | What breaks if you ignore it | How Stratus handles it |
|---|---|---|
| Republishes corrected files for closed months | Appends double-count; merges orphan rows | `delete+insert` by month, so any partition re-runs exactly |
| Serves an HTML error page under HTTP 200 | A "successful" run lands garbage in the lake | Payload must parse as Parquet with rows before promotion |
| Adds and renames columns between years | Staging models break, or worse, silently null out | `union_by_name` reads + a non-strict pandera contract |
| Records tips only on card payments | Tipping analysis shows a 40% collapse that never happened | `is_tip_observable` travels with every fact row |
| Ships meter faults, GPS dropouts, refunds | Averages drift; nobody can say by how much | Rows are flagged in silver, excluded in gold, and **counted** in `agg_data_quality_by_month` |
| Publishes ~2 months in arrears | A first-of-month schedule produces nothing but 404s | The schedule lags deliberately; 404 is terminal, not retried |

The last row of that table is the one that matters most. **Data quality is a
product of this pipeline, not a log line.** When revenue drops, an analyst can
answer "did the city get quieter, or did we drop more rows?" with a query
instead of an afternoon in orchestrator logs.

---

## Quickstart

The full pipeline runs end to end on deterministic synthetic data — **no network,
no credentials, no cloud account.**

```bash
git clone https://github.com/priyank1510/stratus-lakehouse.git
cd stratus-lakehouse

python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install

make demo        # fixture → bronze view → seeds → dbt build (models + tests)
```

Then query it:

```bash
stratus sql "select partition_month, source_rows, rejected_rows, rejection_rate
             from gold.agg_data_quality_by_month"

stratus sql "select zone_name, trip_count, revenue_per_occupied_minute
             from gold.agg_zone_daily_performance
             order by revenue_per_occupied_minute desc limit 10"
```

Against the real feed:

```bash
stratus ingest --dataset yellow --start 2024-01-01 --end 2024-06-01
stratus register --dataset yellow
dbt build --project-dir dbt --profiles-dir dbt
```

Orchestrated, with the asset graph and partition backfill UI:

```bash
make dev        # Dagster at http://localhost:3000
```

---

## Architecture

### Bronze — immutable landing

`src/stratus/ingest/tlc.py` downloads one month per partition and writes it to
`{lake}/bronze/yellow/month=YYYY-MM/data.parquet`.

Four properties make this safe to re-run from a cron, a backfill, or a 3am
incident:

- **Idempotent.** An existing partition is skipped unless `--force` is passed.
- **Atomic.** Bytes land on a temporary key and are moved into place only after
  the full payload is persisted. A crashed task never leaves a half-written file
  for a downstream reader.
- **Verified.** The payload must parse as Parquet with a non-zero row count
  before promotion.
- **Retried, selectively.** Transport faults back off exponentially. A 404 is
  terminal — it means the month is not published yet, and retrying it is just a
  slower way to fail.

Storage goes through `fsspec`, so the identical code path writes to a local
directory in tests and to S3 in production. Only credentials change.

### The contract gate

Between bronze and silver, a [pandera](https://pandera.readthedocs.io) contract
(`src/stratus/contracts/trips.py`) runs as a **blocking Dagster asset check**.

It deliberately does not fail on the first bad row. The real feed is dirty in
small, known ways, and a pipeline that pages an engineer over one malformed
record gets its alerts muted within a week. Instead, failing rows are
quarantined, counted and attached to the asset as metadata — and the run fails
only when the quarantine rate crosses a threshold. **One bad record is noise;
a 40% quarantine rate is an incident, and the two should not look alike.**

### Silver — typed, flagged, unfiltered

`stg_yellow_trips` renames to snake_case, casts to stable types, derives the
measures every mart needs, and attaches `is_valid_trip`.

It does **not** filter. The verdict travels with the row so that the gold layer
chooses its own tolerance and the exclusion rate stays queryable. "How many trips
did we drop, and why" should be a `select`, not archaeology.

### Gold — marts and observability

| Model | Grain | Purpose |
|---|---|---|
| `dim_zone` | zone | Conformed dimension with an explicit unknown member (`-1`) so facts join without losing rows |
| `fct_trips` | trip | Incremental by month, `delete+insert`, hashed surrogate key |
| `agg_zone_daily_performance` | zone × day | Operations dashboard: median and p90 fares, revenue per occupied minute |
| `agg_hourly_demand` | borough × dow × hour | Demand surface for fleet positioning, single-pass window functions |
| `agg_data_quality_by_month` | month | Acceptance, rejection and a per-reason breakdown |

Two singular tests guard the things schema tests cannot:

- **`assert_fact_revenue_reconciles_to_staging`** — gross revenue in the fact
  table must equal gross revenue over accepted staging rows, month by month. A
  failure means the `dim_zone` join duplicated or dropped rows: the most
  expensive silent bug a star schema can carry, because every downstream number
  stays *plausible* while being wrong.
- **`assert_rejection_rate_within_tolerance`** — a month rejecting more than 5%
  of rows fails the build. Either the publisher changed something or our rules
  have aged out; both need a human before the marts are trusted.

### Orchestration

Assets are deliberately thin. Each one delegates to a plain function in
`stratus` that knows nothing about Dagster, so the business logic is unit-tested
without an orchestrator and portable if the orchestrator is ever replaced.

Monthly partitions mean a backfill is a selection in the UI, and a single bad
month is a single re-run — not a full rebuild.

---

## Testing

```bash
make ci        # ruff · mypy --strict · pytest
```

The suite covers the failure modes, not the happy path:

- an HTTP 200 carrying an HTML error page is rejected and **not** stored
- a crash during the move leaves no partial file at the destination
- a second ingest of the same month issues zero HTTP requests
- a transient 503 is retried; a 404 is not
- contract breaches below threshold quarantine, above threshold raise

CI additionally runs the **whole pipeline** against synthetic partitions, then
runs `dbt build` a second time and asserts the row count is unchanged — which is
what actually proves the incremental models are idempotent, rather than
asserting it in a comment.

CI never touches the public CDN. A test suite that depends on someone else's
uptime is a test suite that fails for reasons nobody on the team can fix.

---

## Project layout

```
src/stratus/            orchestrator-agnostic library
  config.py             typed, environment-driven settings
  io/storage.py         atomic fsspec writes
  ingest/tlc.py         idempotent, verified, selectively-retried ingestion
  contracts/trips.py    pandera contract + quarantine policy
  warehouse.py          DuckDB connection and bronze registration
  cli.py                operator CLI (ingest, register, sql, config)
src/stratus_dagster/    asset graph, checks, schedules, resources
dbt/                    medallion models, tests, seeds, macros
scripts/                deterministic fixture generator
tests/                  unit tests, no network
docs/                   architecture notes and ADRs
```

## Configuration

Everything is environment-driven (`STRATUS_*`), so one image runs unchanged
locally, in CI and in production. See [`.env.example`](.env.example).

| Variable | Default | Notes |
|---|---|---|
| `STRATUS_LAKE_ROOT` | `./data/lake` | Local path or `s3://bucket/prefix` |
| `STRATUS_WAREHOUSE_PATH` | `./data/warehouse/stratus.duckdb` | Serving layer |
| `STRATUS_ENVIRONMENT` | `local` | Selects the dbt target |
| `STRATUS_LOG_CONSOLE` | `0` | `1` for readable logs; JSON otherwise |

## Documentation

- [Architecture](docs/architecture.md) — layers, data flow, scaling path
- [ADR 0001](docs/adr/0001-duckdb-as-the-query-engine.md) — why DuckDB
- [ADR 0002](docs/adr/0002-dagster-over-airflow.md) — why Dagster
- [ADR 0003](docs/adr/0003-flag-dont-filter-in-silver.md) — why silver does not filter

## License

MIT — see [LICENSE](LICENSE).

Trip data © NYC Taxi & Limousine Commission, published under the
[TLC trip-record terms](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
