{#
  One row per hour of weather: the second source in the star schema.
  fact_trips links to it by the hour the trip was picked up (weather_hour_key).
#}

select
    weather_hour                                        as weather_hour_key,
    weather_date,
    hour_of_day,
    temperature_c,
    precipitation_mm,
    rain_mm,
    snowfall_cm,
    snow_depth_cm,
    weather_code,
    wind_speed_kmh,
    snowfall_cm > 0                                     as is_snowing,
    case
        when snowfall_cm = 0 then '0 none'
        when snowfall_cm < {{ var('snow_moderate_cm_per_hour') }} then '1 light'
        when snowfall_cm < {{ var('snow_heavy_cm_per_hour') }} then '2 moderate'
        else '3 heavy'
    end                                                 as snow_intensity
from {{ ref('stg_weather_hourly') }}
