# ADR 0003 — Flag, don't filter, in the silver layer

**Status:** Accepted
**Date:** 2025-11-21

## Context

Around 2–4% of TLC trip records are not usable: dropoff timestamps before
pickup, zero-distance trips that were nonetheless charged, refunds posted as
negative totals, and meters left running for days.

These rows have to be excluded from analytics. The question is *where*.

## Decision

`stg_yellow_trips` computes an `is_valid_trip` boolean and emits **every** source
row. The gold layer applies the filter.

## Rationale

**Filtering in silver destroys the evidence.** Once the rows are gone, "revenue
is down 8% this month" and "we excluded 8% more rows this month" are
indistinguishable without re-reading raw Parquet. That ambiguity costs more
trust than any individual bad row ever does.

**Exclusion is a business rule, not a technical one.** A fraud investigation
wants the negative amounts. A fleet-utilisation study wants the overnight
meters. Hard-coding one tolerance into the shared layer forces every consumer to
accept it or rebuild from bronze.

**It makes quality measurable for free.** `agg_data_quality_by_month` is a
`group by` over silver. Had silver filtered, that table would need a second,
parallel path back to the raw data — the kind of duplicated logic that drifts.

## Consequences

**Good.** Rejection rates are queryable per month and per reason. The 5%
tolerance test has something to test. Changing the business rule is a one-line
change in `fct_trips`, not a reprocessing of history. Silver stays a faithful,
auditable projection of the source.

**Bad.** Silver is larger than it needs to be and every consumer must remember
to apply `is_valid_trip`. A naive `select avg(total_amount) from
stg_yellow_trips` returns a wrong number.

**Mitigation.** Marts, not staging models, are the documented consumption
surface; staging is described as internal in `_staging.yml`. The
reconciliation test asserts that `fct_trips` revenue equals staging revenue
*over accepted rows only*, which fails loudly if the filter is ever dropped
from the fact model.
