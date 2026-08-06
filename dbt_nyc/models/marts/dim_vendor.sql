{{ config(materialized='view') }}

with members as (
    select distinct
        toInt32(vendor_id) as vendor_id,
        multiIf(
            vendor_id = 1, 'Creative Mobile Technologies',
            vendor_id = 2, 'VeriFone Inc',
            vendor_id = 6, 'Mobility Technology Partners',
            vendor_id = 7, 'Other vendor',
            'Unknown'
        ) as vendor_name
    from {{ ref('stg_yellow_trips') }}
    where vendor_id is not null
), scd_members as (
    select
        toInt32(row_number() over (order by vendor_id)) as vendor_sk,
        vendor_id,
        vendor_name,
        toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
        toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
        toBool(1) as is_current,
        now64(6, 'UTC') as created_date,
        now64(6, 'UTC') as updated_date,
        'nyc_tlc' as source_system
    from members
)
select toInt32(0) as vendor_sk, toInt32(-1) as vendor_id, 'Unknown' as vendor_name,
       toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
       toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
       toBool(1) as is_current, now64(6, 'UTC') as created_date,
       now64(6, 'UTC') as updated_date, 'system' as source_system
union all
select * from scd_members
