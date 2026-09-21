select
    row_number() over (order by p.product_id)::bigint as product_key,
    p.product_id,
    p.product_category_name,
    t.product_category_name_english,
    p.product_weight_g::double as product_weight_g,
    p.product_length_cm::double as product_length_cm,
    p.product_height_cm::double as product_height_cm,
    p.product_width_cm::double as product_width_cm
from {{ ref('stg_products') }} as p
left join {{ ref('stg_category_translation') }} as t
    on p.product_category_name = t.product_category_name
