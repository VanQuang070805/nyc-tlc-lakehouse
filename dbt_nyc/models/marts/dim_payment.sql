{{ config(materialized='view') }}

with members as (
    select distinct
        toInt32(payment_type) as payment_type_id,
        multiIf(
            payment_type = 1, 'Credit card', payment_type = 2, 'Cash',
            payment_type = 3, 'No charge', payment_type = 4, 'Dispute',
            payment_type = 5, 'Unknown code', payment_type = 6, 'Voided trip',
            'Unknown code'
        ) as payment_description
    from {{ ref('stg_yellow_trips') }}
    where payment_type is not null
), scd_members as (
    select
        toInt32(row_number() over (order by payment_type_id)) as payment_sk,
        payment_type_id,
        payment_description,
        toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
        toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
        toBool(1) as is_current, now64(6, 'UTC') as created_date,
        now64(6, 'UTC') as updated_date, 'nyc_tlc' as source_system
    from members
)
select toInt32(0) as payment_sk, toInt32(-1) as payment_type_id,
       'Unknown' as payment_description,
       toDateTime64('1900-01-01 00:00:00', 6, 'UTC') as effective_date,
       toDateTime64('9999-12-31 23:59:59', 6, 'UTC') as expiry_date,
       toBool(1) as is_current, now64(6) as created_date,
       now64(6) as updated_date, 'system' as source_system
union all
select * from scd_members
