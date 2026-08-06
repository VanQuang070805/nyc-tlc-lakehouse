{{ config(materialized='view') }}

with members as (
    select distinct
        toInt32(rate_code_id) as rate_code_id,
        multiIf(
            rate_code_id = 1, 'Standard rate', rate_code_id = 2, 'JFK',
            rate_code_id = 3, 'Newark', rate_code_id = 4, 'Nassau or Westchester',
            rate_code_id = 5, 'Negotiated fare', rate_code_id = 6, 'Group ride',
            rate_code_id = 99, 'Unknown code', 'Unknown code'
        ) as rate_code_name
    from {{ ref('stg_yellow_trips') }}
    where rate_code_id is not null
), scd_members as (
    select
        toInt32(row_number() over (order by rate_code_id)) as rate_code_sk,
        rate_code_id,
        rate_code_name,
        rate_code_name as rate_code_description,
        toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
        toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
        toBool(1) as is_current, now64(6, 'UTC') as created_date,
        now64(6, 'UTC') as updated_date, 'nyc_tlc' as source_system
    from members
)
select toInt32(0) as rate_code_sk, toInt32(-1) as rate_code_id,
       'Unknown' as rate_code_name, 'Unknown' as rate_code_description,
       toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
       toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
       toBool(1) as is_current, now64(6, 'UTC') as created_date,
       now64(6, 'UTC') as updated_date, 'system' as source_system
union all
select * from scd_members
