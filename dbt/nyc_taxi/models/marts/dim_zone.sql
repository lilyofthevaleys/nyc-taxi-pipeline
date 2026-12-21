{# One row per taxi zone: where a trip starts or ends. #}

select
    location_id     as zone_key,
    zone_name,
    borough,
    service_zone,
    is_known_zone
from {{ ref('stg_taxi_zones') }}
