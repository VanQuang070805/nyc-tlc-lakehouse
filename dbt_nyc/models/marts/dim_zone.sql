{{ config(materialized='view') }}

with members as (
    select distinct
        location_id,
        borough,
        zone,
        service_zone
    from {{ ref('stg_taxi_zone') }}
    where location_id is not null
),
scd_members as (
    select
        toInt32(row_number() over (order by location_id)) as zone_sk,
        location_id,
        borough,
        zone,
        service_zone,
        toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
        toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
        toBool(1) as is_current,
        now64(6, 'UTC') as created_date,
        now64(6, 'UTC') as updated_date,
        'nyc_tlc' as source_system
    from members
)
select
    toInt32(0) as zone_sk,
    toInt32(-1) as location_id,
    'Unknown' as borough,
    'Unknown' as zone,
    'Unknown' as service_zone,
    toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
    toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
    toBool(1) as is_current,
    now64(6, 'UTC') as created_date,
    now64(6, 'UTC') as updated_date,
    'system' as source_system
union all
select * from scd_members
