{{ config(materialized = 'table', tags = ['gold']) }}

/*
  Grain: one row per pickup zone per day.

  This is the table the operations dashboard reads. Percentiles come from
  DuckDB's `quantile_cont`, because a mean fare is dragged around by the airport
  runs and tells a dispatcher almost nothing about a typical fare in their zone.
*/

with trips as (

    select * from {{ ref('fct_trips') }}

),

aggregated as (

    select
        pickup_date,
        pickup_location_id,

        count(*)                                     as trip_count,
        count(distinct vendor_id)                    as active_vendor_count,
        sum(passenger_count)                         as passenger_count,

        {{ to_cents('sum(total_amount)') }}          as gross_revenue,
        {{ to_cents('avg(total_amount)') }}          as mean_fare,
        {{ to_cents('quantile_cont(total_amount, 0.5)') }}  as median_fare,
        {{ to_cents('quantile_cont(total_amount, 0.9)') }}  as p90_fare,

        round(avg(trip_distance_miles), 3)           as mean_distance_miles,
        round(avg(trip_duration_minutes), 2)         as mean_duration_minutes,
        round(avg(average_speed_mph), 2)             as mean_speed_mph,

        -- Tip rate is computed only over trips where a tip is actually observable.
        round(
            avg(case when is_tip_observable then tip_rate end),
            4
        )                                            as mean_tip_rate,

        sum(case when is_airport_trip then 1 else 0 end) as airport_trip_count,

        round(
            sum(case when is_airport_trip then 1 else 0 end) * 1.0 / count(*),
            4
        )                                            as airport_trip_share

    from trips
    group by 1, 2

)

select
    aggregated.*,
    dim_zone.borough,
    dim_zone.zone_name,
    dim_zone.service_zone,

    {{ to_cents('aggregated.gross_revenue / nullif(aggregated.trip_count, 0)') }}
        as revenue_per_trip,

    -- Revenue per minute of occupied time: the metric fleet managers actually
    -- optimise, and the one that ranks a short dense zone above a long airport run.
    {{ to_cents(
        'aggregated.gross_revenue / nullif(aggregated.trip_count * aggregated.mean_duration_minutes, 0)'
    ) }} as revenue_per_occupied_minute

from aggregated
inner join {{ ref('dim_zone') }} as dim_zone
    on aggregated.pickup_location_id = dim_zone.location_id
