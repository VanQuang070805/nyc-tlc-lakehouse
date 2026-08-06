{{ config(materialized='view') }}

-- Grain: exactly one validated Yellow Taxi trip from Silver.
-- The two zone keys are role-playing foreign keys to the same dim_zone.
select
    s.silver_row_id as trip_id,
    toInt32(ifNull(pickup_date.date_sk, 0)) as pickup_date_sk,
    toInt32(ifNull(dropoff_date.date_sk, 0)) as dropoff_date_sk,
    toInt32(ifNull(pickup_zone.zone_sk, 0)) as pickup_zone_sk,
    toInt32(ifNull(dropoff_zone.zone_sk, 0)) as dropoff_zone_sk,
    toInt32(ifNull(v.vendor_sk, 0)) as vendor_sk,
    toInt32(ifNull(rc.rate_code_sk, 0)) as rate_code_sk,
    toInt32(ifNull(p.payment_sk, 0)) as payment_sk,
    s.pickup_datetime,
    s.dropoff_datetime,
    s.passenger_count,
    s.trip_distance,
    s.fare_amount,
    s.extra,
    s.mta_tax,
    s.tip_amount,
    s.tolls_amount,
    s.improvement_surcharge,
    s.congestion_surcharge,
    s.total_amount,
    s.source_month,
    s.source_file,
    s.pipeline_run_id,
    s.ingestion_ts,
    s.source_checksum
from {{ ref('stg_yellow_trips') }} as s
left join {{ ref('dim_date') }} as pickup_date
    on pickup_date.date_key = toInt32(toYYYYMMDD(toDate(s.pickup_datetime)))
left join {{ ref('dim_date') }} as dropoff_date
    on dropoff_date.date_key = toInt32(toYYYYMMDD(toDate(s.dropoff_datetime)))
left join {{ ref('dim_zone') }} as pickup_zone
    on pickup_zone.location_id = toInt32(s.pu_location_id) and pickup_zone.is_current
left join {{ ref('dim_zone') }} as dropoff_zone
    on dropoff_zone.location_id = toInt32(s.do_location_id) and dropoff_zone.is_current
left join {{ ref('dim_vendor') }} as v
    on v.vendor_id = toInt32(s.vendor_id) and v.is_current
left join {{ ref('dim_rate_code') }} as rc
    on rc.rate_code_id = toInt32(s.rate_code_id) and rc.is_current
left join {{ ref('dim_payment') }} as p
    on p.payment_type_id = toInt32(s.payment_type) and p.is_current
