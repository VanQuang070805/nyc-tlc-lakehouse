select
    order_id,
    avg(review_score)::double as review_score
from {{ ref('stg_reviews') }}
group by order_id
