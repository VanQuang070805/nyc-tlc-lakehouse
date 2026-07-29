{{ config(materialized='table', order_by=['rate_code_id', 'valid_from']) }}

with snapshot_rows as (
    select
        toInt32(assumeNotNull(rate_code_id)) as rate_code_id,
        rate_code_name,
        dbt_scd_id,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (
            partition by rate_code_id
            order by dbt_valid_from, dbt_scd_id
        ) as version
    from {{ ref('snap_dim_rate_code') }}
),
members as (
    select
        toUInt64(cityHash64(concat('rate|', toString(rate_code_id), '|', toString(dbt_scd_id)))) as rate_code_sk,
        rate_code_id,
        rate_code_name,
        if(
            version = 1,
            toDateTime64('1900-01-01 00:00:00', 6, 'UTC'),
            toDateTime64(dbt_valid_from, 6, 'UTC')
        ) as valid_from,
        ifNull(
            toDateTime64(dbt_valid_to, 6, 'UTC'),
            toDateTime64('9999-12-31 23:59:59', 6, 'UTC')
        ) as valid_to,
        if(isNull(dbt_valid_to), 1, 0) as is_current,
        toUInt32(version) as version,
        toString(dbt_scd_id) as record_hash
    from snapshot_rows
)
select
    toUInt64(0) as rate_code_sk,
    toInt32(-1) as rate_code_id,
    'Unknown' as rate_code_name,
    toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as valid_from,
    toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as valid_to,
    toUInt8(1) as is_current,
    toUInt32(0) as version,
    'unknown' as record_hash
union all
select
    rate_code_sk,
    rate_code_id,
    rate_code_name,
    valid_from,
    valid_to,
    toUInt8(is_current),
    version,
    record_hash
from members
