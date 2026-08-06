{{ config(materialized='view') }}

-- SCD Type 0 calendar. It is deterministic and generated through 2030-12-31.
with date_rows as (
    select addDays(toDate('2023-01-01'), number) as date_day
    from numbers(dateDiff('day', toDate('2023-01-01'), toDate('2031-01-01')))
), members as (
    select
        toInt32(row_number() over (order by date_day)) as date_sk,
        toInt32(toYYYYMMDD(date_day)) as date_key,
        date_day,
        toInt32(toYear(date_day)) as year,
        toInt32(toMonth(date_day)) as month,
        arrayElement(['January','February','March','April','May','June','July','August','September','October','November','December'], toMonth(date_day)) as month_name,
        toInt32(toQuarter(date_day)) as quarter,
        concat('Q', toString(toQuarter(date_day))) as quarter_name,
        toInt32(toWeek(date_day)) as week_of_year,
        toInt32(toDayOfWeek(date_day)) as day_of_week,
        arrayElement(['Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday'], toDayOfWeek(date_day)) as day_name,
        toBool(toDayOfWeek(date_day) in (6, 7)) as is_weekend,
        toBool(toYear(date_day) = 2024) as is_2024_reporting_period
    from date_rows
)
select
    toInt32(0) as date_sk, toInt32(0) as date_key, toDate('1970-01-01') as date_day,
    toInt32(0) as year, toInt32(0) as month, 'Unknown' as month_name,
    toInt32(0) as quarter, 'Unknown' as quarter_name, toInt32(0) as week_of_year,
    toInt32(0) as day_of_week, 'Unknown' as day_name, toBool(0) as is_weekend,
    toBool(0) as is_2024_reporting_period
union all
select * from members
