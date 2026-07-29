{% snapshot snap_dim_rate_code %}

{{
    config(
        target_schema='gold',
        unique_key='rate_code_id',
        strategy='check',
        check_cols=['rate_code_name'],
        invalidate_hard_deletes=True
    )
}}

select
    toInt32(rate_code_id) as rate_code_id,
    multiIf(
        rate_code_id = 1, 'Standard rate',
        rate_code_id = 2, 'JFK',
        rate_code_id = 3, 'Newark',
        rate_code_id = 4, 'Nassau or Westchester',
        rate_code_id = 5, 'Negotiated fare',
        rate_code_id = 6, 'Group ride',
        rate_code_id = 99, 'Unknown code',
        'Unknown code'
    ) as rate_code_name
from (
    select distinct rate_code_id
    from {{ source('silver', 'yellow_trips') }}
    where rate_code_id is not null
)

{% endsnapshot %}
