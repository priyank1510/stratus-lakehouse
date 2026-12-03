{{ config(materialized = 'table', tags = ['gold', 'observability']) }}

/*
  Grain: one row per source month.

  Data quality is treated as a first-class product of the pipeline, not a log
  line. Exposing the exclusion rate as a queryable table is what lets an analyst
  answer "is last month's revenue down, or did we just drop more rows?" without
  reading orchestrator logs — the question that costs the most trust when it has
  no quick answer.
*/

select
    partition_month,

    count(*)                                              as source_rows,
    sum(case when is_valid_trip then 1 else 0 end)        as accepted_rows,
    sum(case when not is_valid_trip then 1 else 0 end)    as rejected_rows,
    round(
        sum(case when not is_valid_trip then 1 else 0 end) * 1.0 / count(*),
        5
    )                                                     as rejection_rate,

    -- Rejection reasons, counted independently: one row can fail several.
    sum(case when dropoff_at <= pickup_at then 1 else 0 end)         as reason_non_positive_duration,
    sum(case when trip_distance_miles <= 0 then 1 else 0 end)        as reason_zero_distance,
    sum(case when total_amount < 0 then 1 else 0 end)                as reason_negative_amount,
    sum(case when coalesce(average_speed_mph, 0) >= 100 then 1 else 0 end)
        as reason_implausible_speed,
    sum(
        case
            when trip_duration_minutes > {{ var('max_trip_hours') }} * 60 then 1
            else 0
        end
    )                                                                as reason_excessive_duration,

    min(pickup_at)                                        as earliest_pickup_at,
    max(pickup_at)                                        as latest_pickup_at

from {{ ref('stg_yellow_trips') }}
group by 1
order by 1
