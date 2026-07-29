{% snapshot snap_dim_vendor %}

{{
    config(
        target_schema='gold',
        unique_key='vendor_id',
        strategy='check',
        check_cols=['vendor_name'],
        invalidate_hard_deletes=True
    )
}}

select
    toInt32(vendor_id) as vendor_id,
    multiIf(
        vendor_id = 1, 'Creative Mobile Technologies',
        vendor_id = 2, 'VeriFone Inc',
        vendor_id = 6, 'Mobility Technology Partners',
        vendor_id = 7, 'Other vendor',
        'Unknown'
    ) as vendor_name
from (
    select distinct vendor_id
    from {{ source('silver', 'yellow_trips') }}
    where vendor_id is not null
)

{% endsnapshot %}
