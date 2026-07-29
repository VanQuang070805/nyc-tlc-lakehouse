{{ config(materialized='table') }}

with daily_rows as (
    select
        toDate(assumeNotNull(pickup_datetime)) as trip_date,
        source_month,
        pu_location_id,
        any(ingestion_ts) as ingestion_ts,
        count() as trip_count,
        sum(trip_distance) as total_distance,
        sum(fare_amount) as total_fare_amount,
        sum(total_amount) as total_amount
    from {{ ref('stg_yellow_trips') }}
    group by
        trip_date,
        source_month,
        pu_location_id
)
select
    ifNull(dd.date_sk, toUInt32(0)) as date_sk,
    daily_rows.trip_date,
    ifNull(dz.zone_sk, toUInt32(0)) as pickup_zone_sk,
    daily_rows.source_month,
    daily_rows.pu_location_id,
    daily_rows.trip_count,
    daily_rows.total_distance,
    daily_rows.total_fare_amount,
    daily_rows.total_amount
from daily_rows
left join {{ ref('dim_date') }} as dd
    on dd.date_key = toUInt32(toYYYYMMDD(daily_rows.trip_date))
asof left join {{ ref('dim_zone') }} as dz
    on dz.location_id = toInt32(ifNull(daily_rows.pu_location_id, -1))
   and dz.valid_from <= daily_rows.ingestion_ts
