select
    cast(LocationID as int64)   as location_id,
    Borough                     as borough,
    Zone                        as zone_name,
    service_zone,
    -- 264 and 265 are "Unknown" and "Outside of NYC": not a real zone in the city
    LocationID not in (264, 265) as is_known_zone
from {{ source('raw', 'taxi_zones') }}
