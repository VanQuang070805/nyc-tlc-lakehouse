select
    row_number() over (order by i.order_id, i.order_item_id)::bigint as order_item_key,
    i.order_id,
    i.order_item_id::integer as order_item_id,
    cast(strftime(cast(o.order_purchase_timestamp as date), '%Y%m%d') as integer) as purchase_date_key,
    cast(strftime(cast(o.order_delivered_customer_date as date), '%Y%m%d') as integer) as delivered_date_key,
    c.customer_key,
    p.product_key,
    s.seller_key,
    o.order_status,
    i.price::double as price,
    i.freight_value::double as freight_value,
    (i.price + i.freight_value)::double as item_total,
    r.review_score,
    datediff('day', o.order_purchase_timestamp, o.order_delivered_customer_date) as delivery_days,
    datediff('day', o.order_estimated_delivery_date, o.order_delivered_customer_date) as delivery_delay_days,
    o.order_delivered_customer_date is not null as is_delivered,
    o.order_delivered_customer_date > o.order_estimated_delivery_date as is_late_delivery,
    i.shipping_limit_date
from {{ ref('stg_order_items') }} as i
inner join {{ ref('stg_orders') }} as o
    on i.order_id = o.order_id
inner join {{ ref('dim_customer') }} as c
    on o.customer_id = c.customer_id
inner join {{ ref('dim_product') }} as p
    on i.product_id = p.product_id
inner join {{ ref('dim_seller') }} as s
    on i.seller_id = s.seller_id
left join {{ ref('int_order_reviews') }} as r
    on i.order_id = r.order_id
