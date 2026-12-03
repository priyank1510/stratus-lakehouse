{{ config(materialized = 'view', tags = ['silver']) }}

/*
  Conformed zone dimension sourced from the TLC's published lookup table.
  Seeded rather than ingested: it is 265 rows that change at most once a year,
  so version-controlling it makes zone renames reviewable in a pull request.
*/

select
    cast(location_id as integer) as location_id,
    borough,
    zone                         as zone_name,
    service_zone,

    -- Airport zones drive a disproportionate share of revenue and are analysed
    -- separately in nearly every downstream question, so the flag lives here
    -- rather than being re-derived in each mart.
    location_id in (1, 132, 138)  as is_airport_zone

from {{ ref('taxi_zone_lookup') }}
where borough != 'Unknown'
