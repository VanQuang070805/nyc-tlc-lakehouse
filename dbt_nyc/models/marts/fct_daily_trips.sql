{{ config(materialized='table') }}

select
    toDate(pickup_datetime) as trip_date,
    source_month,
    pu_location_id,
    count() as trip_count,
    sum(trip_distance) as total_distance,
    sum(fare_amount) as total_fare_amount,
    sum(total_amount) as total_amount
from {{ ref('stg_yellow_trips') }}
group by
    trip_date,
    source_month,
    pu_location_id
