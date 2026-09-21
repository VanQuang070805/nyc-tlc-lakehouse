select
    row_number() over (order by s.seller_id)::bigint as seller_key,
    s.seller_id,
    s.seller_city,
    s.seller_state,
    g.geolocation_lat::double as seller_lat,
    g.geolocation_lng::double as seller_longitude
from {{ ref('stg_sellers') }} as s
left join {{ ref('stg_geolocation') }} as g
    on s.seller_zip_code_prefix = g.geolocation_zip_code_prefix
