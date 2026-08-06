{{ config(materialized='view') }}

-- Silver already owns cleansing, type standardization, null removal,
-- duplicate removal and source-specific normalization.
-- The model name is retained for compatibility with existing downstream marts.
select
    -- Silver is stored as the canonical Iceberg contract and does not carry
    -- the old ClickHouse loader's physical source_row_id. Build a stable row
    -- identifier from the immutable source row values for the fact key.
    cityHash64(concat(
        source_file, '|', toString(pickup_datetime), '|',
        toString(dropoff_datetime), '|', toString(vendor_id), '|',
        toString(pu_location_id), '|', toString(do_location_id), '|',
        toString(passenger_count), '|', toString(trip_distance), '|',
        toString(rate_code_id), '|', toString(payment_type), '|',
        toString(fare_amount), '|', toString(extra), '|', toString(mta_tax), '|',
        toString(tip_amount), '|', toString(tolls_amount), '|',
        toString(improvement_surcharge), '|', toString(congestion_surcharge), '|',
        toString(total_amount)
    )) as silver_row_id,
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
    payment_type,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    total_amount
from {{ source('silver', 'tlc_trips') }}
