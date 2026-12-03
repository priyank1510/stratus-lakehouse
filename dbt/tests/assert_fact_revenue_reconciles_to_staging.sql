/*
  Reconciliation test.

  Gross revenue in the fact table must equal gross revenue over the accepted rows
  in staging, month by month. A failure here means the join to `dim_zone`
  duplicated or dropped rows — the single most expensive silent bug a star schema
  can carry, because every downstream number stays plausible while being wrong.

  A one-cent tolerance per month absorbs float rounding introduced by `to_cents`.
*/

with fact_revenue as (

    select
        partition_month,
        sum(total_amount) as revenue
    from {{ ref('fct_trips') }}
    group by 1

),

staging_revenue as (

    select
        partition_month,
        round(sum(total_amount), 2) as revenue
    from {{ ref('stg_yellow_trips') }}
    where is_valid_trip
    group by 1

)

select
    staging_revenue.partition_month,
    staging_revenue.revenue as expected_revenue,
    fact_revenue.revenue    as actual_revenue
from staging_revenue
full outer join fact_revenue
    on staging_revenue.partition_month = fact_revenue.partition_month
where abs(coalesce(staging_revenue.revenue, 0) - coalesce(fact_revenue.revenue, 0)) > 0.01
