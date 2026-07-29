{{ config(materialized='table') }}

select distinct
    toDate(pickup_datetime) as date_day,
    toYear(toDate(pickup_datetime)) as year,
    toMonth(toDate(pickup_datetime)) as month,
    toQuarter(toDate(pickup_datetime)) as quarter,
    toDayOfWeek(toDate(pickup_datetime)) as day_of_week,
    if(toDayOfWeek(toDate(pickup_datetime)) in (6, 7), 1, 0) as is_weekend
from {{ source('silver', 'yellow_trips') }}
where pickup_datetime is not null
