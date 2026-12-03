{{ config(materialized = 'table', tags = ['gold']) }}

/*
  Grain: one row per borough per day-of-week per hour.

  Produces the demand surface used for fleet positioning. The share columns are
  computed with window functions rather than a self-join so the whole thing stays
  a single pass over the fact table.
*/

with hourly as (

    select
        pickup_borough,
        pickup_day_of_week,
        pickup_hour,
        count(*)                            as trip_count,
        {{ to_cents('sum(total_amount)') }} as gross_revenue,
        round(avg(average_speed_mph), 2)    as mean_speed_mph,
        count(distinct pickup_date)         as observed_days
    from {{ ref('fct_trips') }}
    group by 1, 2, 3

)

select
    pickup_borough,
    pickup_day_of_week,
    pickup_hour,
    trip_count,
    gross_revenue,
    mean_speed_mph,
    observed_days,

    round(trip_count * 1.0 / nullif(observed_days, 0), 1) as mean_trips_per_day,

    round(
        trip_count * 1.0
        / nullif(sum(trip_count) over (partition by pickup_borough), 0),
        5
    ) as share_of_borough_demand,

    rank() over (
        partition by pickup_borough, pickup_day_of_week
        order by trip_count desc
    ) as hour_rank_within_day

from hourly
