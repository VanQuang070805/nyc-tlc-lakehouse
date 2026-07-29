{% snapshot snap_dim_zone %}

{{
    config(
        target_schema='gold',
        unique_key='location_id',
        strategy='check',
        check_cols=['borough', 'zone', 'service_zone'],
        invalidate_hard_deletes=True
    )
}}

select
    toInt32(LocationID) as location_id,
    Borough as borough,
    Zone as zone,
    service_zone
from {{ source('silver', 'taxi_zone') }}

{% endsnapshot %}
