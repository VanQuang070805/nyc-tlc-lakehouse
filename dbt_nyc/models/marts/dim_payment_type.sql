{{ config(materialized='table', order_by=['payment_type_id', 'valid_from']) }}

with snapshot_rows as (
    select
        toInt32(assumeNotNull(payment_type_id)) as payment_type_id,
        payment_type_name,
        dbt_scd_id,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (
            partition by payment_type_id
            order by dbt_valid_from, dbt_scd_id
        ) as version
    from {{ ref('snap_dim_payment_type') }}
),
members as (
    select
        toUInt64(cityHash64(concat('payment|', toString(payment_type_id), '|', toString(dbt_scd_id)))) as payment_type_sk,
        payment_type_id,
        payment_type_name,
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
    toUInt64(0) as payment_type_sk,
    toInt32(-1) as payment_type_id,
    'Unknown' as payment_type_name,
    toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as valid_from,
    toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as valid_to,
    toUInt8(1) as is_current,
    toUInt32(0) as version,
    'unknown' as record_hash
union all
select
    payment_type_sk,
    payment_type_id,
    payment_type_name,
    valid_from,
    valid_to,
    toUInt8(is_current),
    version,
    record_hash
from members
