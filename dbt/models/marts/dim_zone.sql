{{ config(materialized = 'table', tags = ['gold']) }}

/*
  Conformed zone dimension.

  An explicit unknown member is appended so fact rows with an unmatched or
  missing location can use an inner join. Left-joining a fact to a dimension is
  how silent row loss creeps into a warehouse; an unknown member makes the
  mismatch visible as a count against `location_id = -1` instead.
*/

with zones as (

    select
        location_id,
        borough,
        zone_name,
        service_zone,
        is_airport_zone
    from {{ ref('stg_taxi_zones') }}

),

unknown_member as (

    select
        -1              as location_id,
        'Unknown'       as borough,
        'Unknown Zone'  as zone_name,
        'N/A'           as service_zone,
        false           as is_airport_zone

)

select * from zones
union all
select * from unknown_member
