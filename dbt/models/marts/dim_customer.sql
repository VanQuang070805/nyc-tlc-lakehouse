select
    row_number() over (order by c.customer_id)::bigint as customer_key,
    c.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    g.geolocation_lat::double as customer_lat,
    g.geolocation_lng::double as customer_longti,
    current_timestamp as created_at,
    current_timestamp as updated_at,
    current_date as effective_date,
    cast(null as date) as expiry_date,
    true as is_current
from {{ ref('stg_customers') }} as c
left join {{ ref('stg_geolocation') }} as g
    on c.customer_zip_code_prefix = g.geolocation_zip_code_prefix
