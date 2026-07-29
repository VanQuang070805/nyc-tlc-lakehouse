{{ config(materialized='view') }}

select
    source_month,
    source_file,
    pipeline_run_id,
    ingestion_ts,
    source_checksum,
    pickup_datetime,
    dropoff_datetime,
    vendor_id,
    pu_location_id,
    do_location_id,
    passenger_count,
    trip_distance,
    rate_code_id,
    store_and_forward_flag,
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,
    total_amount
from {{ source('silver', 'yellow_trips') }}
where pickup_datetime is not null
