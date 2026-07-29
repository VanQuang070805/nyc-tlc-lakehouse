{% snapshot snap_dim_payment_type %}

{{
    config(
        target_schema='gold',
        unique_key='payment_type_id',
        strategy='check',
        check_cols=['payment_type_name'],
        invalidate_hard_deletes=True
    )
}}

select
    toInt32(payment_type) as payment_type_id,
    multiIf(
        payment_type = 1, 'Credit card',
        payment_type = 2, 'Cash',
        payment_type = 3, 'No charge',
        payment_type = 4, 'Dispute',
        payment_type = 5, 'Unknown code',
        payment_type = 6, 'Voided trip',
        'Unknown code'
    ) as payment_type_name
from (
    select distinct payment_type
    from {{ source('silver', 'yellow_trips') }}
    where payment_type is not null
)

{% endsnapshot %}
