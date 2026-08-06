{{ config(materialized='view') }}

select
    toInt32(location_id) as location_id,
    borough,
    zone,
    service_zone
from {{ source('silver', 'taxi_zone') }}
