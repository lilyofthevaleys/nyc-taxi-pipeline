{#
  One row per hour, New York time, with clear names and units.
  If an hour was ever loaded twice, the newest load wins.
#}

with source as (

    select *
    from {{ source('raw', 'weather_hourly') }}
    where true  -- BigQuery wants a WHERE, GROUP BY or HAVING next to QUALIFY
    qualify row_number() over (partition by time order by _loaded_at desc) = 1

)

select
    -- the API sends "2026-01-25T13:00" in New York time, because we asked for that time zone
    parse_datetime('%Y-%m-%dT%H:%M', time)          as weather_hour,
    _weather_date                                   as weather_date,
    extract(hour from parse_datetime('%Y-%m-%dT%H:%M', time)) as hour_of_day,
    temperature_2m                                  as temperature_c,
    precipitation                                   as precipitation_mm,
    rain                                            as rain_mm,
    snowfall                                        as snowfall_cm,
    -- the API gives snow depth in metres; centimetres are easier to read next to snowfall
    round(snow_depth * 100, 1)                      as snow_depth_cm,
    weather_code,
    wind_speed_10m                                  as wind_speed_kmh,
    _loaded_at                                      as loaded_at
from source
