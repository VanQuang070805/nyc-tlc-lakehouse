{{ config(materialized='view') }}

select
    ifNull(dd.date_sk, toUInt32(0)) as date_sk,
    toUInt32(toYYYYMMDD(toDate(assumeNotNull(s.pickup_datetime)))) as date_key,
    toDate(assumeNotNull(s.pickup_datetime)) as trip_date,
    ifNull(pz.zone_sk, toUInt32(0)) as pickup_zone_sk,
    ifNull(dz.zone_sk, toUInt32(0)) as dropoff_zone_sk,
    ifNull(pt.payment_type_sk, toUInt32(0)) as payment_type_sk,
    ifNull(rc.rate_code_sk, toUInt32(0)) as rate_code_sk,
    ifNull(v.vendor_sk, toUInt32(0)) as vendor_sk,
    s.pickup_datetime,
    s.dropoff_datetime,
    dateDiff('second', s.pickup_datetime, s.dropoff_datetime) / 60.0 as duration_minutes,
    s.passenger_count,
    s.trip_distance,
    s.fare_amount,
    s.extra,
    s.mta_tax,
    s.tip_amount,
    s.tolls_amount,
    s.improvement_surcharge,
    s.congestion_surcharge,
    s.airport_fee,
    s.total_amount,
    s.source_month,
    s.source_file,
    s.pipeline_run_id,
    s.ingestion_ts,
    s.source_checksum
from {{ ref('stg_yellow_trips') }} as s
left join {{ ref('dim_date') }} as dd
    on dd.date_key = toUInt32(toYYYYMMDD(toDate(assumeNotNull(s.pickup_datetime))))
asof left join {{ ref('dim_zone') }} as pz
    on pz.location_id = toInt32(ifNull(s.pu_location_id, -1))
   and pz.valid_from <= s.ingestion_ts
asof left join {{ ref('dim_zone') }} as dz
    on dz.location_id = toInt32(ifNull(s.do_location_id, -1))
   and dz.valid_from <= s.ingestion_ts
asof left join {{ ref('dim_payment_type') }} as pt
    on pt.payment_type_id = toInt32(ifNull(s.payment_type, -1))
   and pt.valid_from <= s.ingestion_ts
asof left join {{ ref('dim_rate_code') }} as rc
    on rc.rate_code_id = toInt32(ifNull(s.rate_code_id, -1))
   and rc.valid_from <= s.ingestion_ts
asof left join {{ ref('dim_vendor') }} as v
    on v.vendor_id = toInt32(ifNull(s.vendor_id, -1))
   and v.valid_from <= s.ingestion_ts
