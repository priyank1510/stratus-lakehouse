{{
  config(
    materialized = 'view',
    tags = ['silver']
  )
}}

/*
  Silver layer for yellow-taxi trips.

  Responsibilities, in order:
    1. rename to the project's snake_case convention
    2. cast to stable types so a publisher type change does not ripple downstream
    3. derive the handful of measures every mart needs, computed once here
    4. flag implausible records instead of dropping them, so the gold layer can
       choose its own tolerance and the exclusion rate stays observable

  Rows are *not* filtered here. `is_valid_trip` carries the verdict; the marts
  apply it. That keeps the silver layer a faithful, auditable projection of the
  source and makes "how many trips did we exclude, and why" a query rather than
  an archaeology exercise.
*/

with source as (

    select * from {{ source('bronze', 'yellow_trips') }}

),

renamed as (

    select
        cast(VendorID              as integer)   as vendor_id,
        cast(tpep_pickup_datetime  as timestamp) as pickup_at,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_at,
        cast(passenger_count       as integer)   as passenger_count,
        cast(trip_distance         as double)    as trip_distance_miles,
        cast(RatecodeID            as integer)   as rate_code_id,
        cast(PULocationID          as integer)   as pickup_location_id,
        cast(DOLocationID          as integer)   as dropoff_location_id,
        cast(payment_type          as integer)   as payment_type_id,
        cast(fare_amount           as double)    as fare_amount,
        cast(extra                 as double)    as extra_amount,
        cast(mta_tax               as double)    as mta_tax_amount,
        cast(tip_amount            as double)    as tip_amount,
        cast(tolls_amount          as double)    as tolls_amount,
        cast(congestion_surcharge  as double)    as congestion_surcharge,
        cast(total_amount          as double)    as total_amount,
        cast(month                 as varchar)   as partition_month
    from source

),

derived as (

    select
        {{ stratus_surrogate_key([
            'vendor_id', 'pickup_at', 'dropoff_at',
            'pickup_location_id', 'dropoff_location_id', 'total_amount'
        ]) }} as trip_key,

        *,

        date_trunc('day', pickup_at)                          as pickup_date,
        extract(hour from pickup_at)                          as pickup_hour,
        extract(dow  from pickup_at)                          as pickup_day_of_week,
        date_diff('second', pickup_at, dropoff_at) / 60.0     as trip_duration_minutes,

        case
            when date_diff('second', pickup_at, dropoff_at) > 0
            then trip_distance_miles
                 / (date_diff('second', pickup_at, dropoff_at) / 3600.0)
        end                                                   as average_speed_mph,

        case
            when fare_amount > 0 then tip_amount / fare_amount
        end                                                   as tip_rate

    from renamed

)

select
    *,

    /*
      A trip is usable when it is chronologically coherent, physically plausible
      and financially non-negative. Each clause below corresponds to a failure
      mode seen in the raw feed: clock skew between meter and dispatch, meters
      left running overnight, GPS dropouts reporting zero distance, and refunds
      posted as negative fares against the original trip.
    */
    (
        dropoff_at > pickup_at
        and trip_duration_minutes <= {{ var('max_trip_hours') }} * 60
        and trip_distance_miles > 0
        and trip_distance_miles < 200
        and total_amount >= 0
        and total_amount <= {{ var('max_fare_amount') }}
        and coalesce(average_speed_mph, 0) < 100
    ) as is_valid_trip

from derived
