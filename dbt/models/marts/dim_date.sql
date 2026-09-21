with dates as (
    select cast(order_purchase_timestamp as date) as date_value from {{ ref('stg_orders') }}
    union
    select cast(order_delivered_customer_date as date) from {{ ref('stg_orders') }}
)
select
    cast(strftime(date_value, '%Y%m%d') as integer) as date_key,
    date_value as date,
    dayname(date_value) as day_of_week,
    monthname(date_value) as month_name,
    extract(month from date_value)::integer as month,
    extract(year from date_value)::integer as year,
    extract(quarter from date_value)::integer as quarter_number,
    concat('Q', extract(quarter from date_value), '-', extract(year from date_value)) as quarter_year,
    false as is_holiday,
    current_timestamp as created_at,
    current_timestamp as updated_at
from dates
where date_value is not null
