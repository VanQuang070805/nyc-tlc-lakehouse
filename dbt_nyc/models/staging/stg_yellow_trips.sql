{{ config(materialized='view') }}

select
    source_month,
    source_file,
    pipeline_run_id,
    ingestion_ts,
    pickup_datetime,
    dropoff_datetime,
    pu_location_id,
    do_location_id,
    passenger_count,
    trip_distance,
    fare_amount,
    total_amount
from {{ source('silver', 'yellow_trips') }}
where pickup_datetime is not null
