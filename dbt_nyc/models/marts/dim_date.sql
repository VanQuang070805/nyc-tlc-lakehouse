{{ config(materialized='table') }}

with date_rows as (
    select distinct
        toDate(assumeNotNull(pickup_datetime)) as date_day
    from {{ source('silver', 'yellow_trips') }}
    where pickup_datetime is not null
),
date_members as (
    select
        toUInt32(row_number() over (order by date_day)) as date_sk,
        toUInt32(toYYYYMMDD(date_day)) as date_key,
        date_day,
        toYear(date_day) as year,
        toMonth(date_day) as month,
        arrayElement(
            ['January', 'February', 'March', 'April', 'May', 'June',
             'July', 'August', 'September', 'October', 'November', 'December'],
            toMonth(date_day)
        ) as month_name,
        toQuarter(date_day) as quarter,
        concat('Q', toString(toQuarter(date_day))) as quarter_name,
        toWeek(date_day) as week_of_year,
        toDayOfWeek(date_day) as day_of_week,
        arrayElement(
            ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'],
            toDayOfWeek(date_day)
        ) as day_name,
        if(toDayOfWeek(date_day) in (6, 7), 1, 0) as is_weekend,
        if(toYear(date_day) = 2024, 1, 0) as is_2024_reporting_period
    from date_rows
)
select
    toUInt32(0) as date_sk,
    toUInt32(0) as date_key,
    toDate('1970-01-01') as date_day,
    toUInt16(0) as year,
    toUInt8(0) as month,
    'Unknown' as month_name,
    toUInt8(0) as quarter,
    'Unknown' as quarter_name,
    toUInt8(0) as week_of_year,
    toUInt8(0) as day_of_week,
    'Unknown' as day_name,
    toUInt8(0) as is_weekend,
    toUInt8(0) as is_2024_reporting_period
union all
select
    date_sk,
    date_key,
    date_day,
    toUInt16(year),
    toUInt8(month),
    month_name,
    toUInt8(quarter),
    quarter_name,
    toUInt8(week_of_year),
    toUInt8(day_of_week),
    day_name,
    toUInt8(is_weekend),
    toUInt8(is_2024_reporting_period)
from date_members
