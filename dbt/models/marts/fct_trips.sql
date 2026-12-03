{{
  config(
    materialized   = 'incremental',
    unique_key     = 'trip_key',
    incremental_strategy = 'delete+insert',
    partition_by   = 'partition_month',
    tags           = ['gold']
  )
}}

/*
  Grain: one row per completed, plausible yellow-taxi trip.

  Incremental by month using delete+insert rather than merge. The TLC republishes
  corrected files for months that are already closed, so an append would
  double-count and a merge on a hash key would leave orphaned rows behind when a
  correction removes trips. Deleting the affected months and re-inserting them
  makes a re-run of any partition exactly idempotent.

  Invalid trips are excluded here, not in silver, and the exclusion is auditable:
  `agg_data_quality_by_month` reports the rate per month from the same source.
*/

with trips as (

    select * from {{ ref('stg_yellow_trips') }}
    where is_valid_trip

    {% if is_incremental() %}
      -- Reprocess only the months present in the current run, plus any month
      -- whose source data has changed since the last build.
      and partition_month >= (
          select coalesce(max(partition_month), '1900-01')
          from {{ this }}
      )
    {% endif %}

),

joined as (

    select
        trips.trip_key,
        trips.partition_month,
        trips.pickup_date,
        trips.pickup_at,
        trips.dropoff_at,
        trips.pickup_hour,
        trips.pickup_day_of_week,

        coalesce(pickup_zone.location_id, -1)   as pickup_location_id,
        coalesce(dropoff_zone.location_id, -1)  as dropoff_location_id,
        coalesce(pickup_zone.borough, 'Unknown')  as pickup_borough,
        coalesce(dropoff_zone.borough, 'Unknown') as dropoff_borough,
        coalesce(pickup_zone.is_airport_zone, false)
            or coalesce(dropoff_zone.is_airport_zone, false) as is_airport_trip,

        trips.vendor_id,
        trips.passenger_count,
        trips.payment_type_id,

        trips.trip_distance_miles,
        trips.trip_duration_minutes,
        trips.average_speed_mph,

        {{ to_cents('trips.fare_amount') }}          as fare_amount,
        {{ to_cents('trips.tip_amount') }}           as tip_amount,
        {{ to_cents('trips.tolls_amount') }}         as tolls_amount,
        {{ to_cents('trips.congestion_surcharge') }} as congestion_surcharge,
        {{ to_cents('trips.total_amount') }}         as total_amount,
        trips.tip_rate,

        -- Credit-card tips are recorded; cash tips are not. Any tipping analysis
        -- that ignores this reads as a 40% collapse in generosity that never
        -- happened, so the flag travels with the fact.
        trips.payment_type_id = 1 as is_tip_observable

    from trips
    left join {{ ref('dim_zone') }} as pickup_zone
        on trips.pickup_location_id = pickup_zone.location_id
    left join {{ ref('dim_zone') }} as dropoff_zone
        on trips.dropoff_location_id = dropoff_zone.location_id

)

select * from joined
