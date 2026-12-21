{{
  config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'pickup_date', 'data_type': 'date', 'granularity': 'day'}
  )
}}

{#
  Grain: one row per pickup hour and pickup borough.
  The marts below only read this small table (about 60 days x 24 hours x 7 boroughs), never
  the 7 million trips again. A daily run replaces only its own days.

  Speed is distance-weighted: total miles / total hours of the trips valid for speed, so a
  few very short trips can't pull the average up or down.
#}

select
    f.pickup_date,
    f.weather_hour_key                                      as pickup_hour,
    z.borough                                               as pickup_borough,
    count(*)                                                as trips,
    sum(f.total_amount)                                     as revenue,
    sum(f.fare_amount)                                      as fare_revenue,
    countif(f.is_valid_for_speed)                           as speed_trips,
    sum(if(f.is_valid_for_speed, f.trip_distance_miles, 0)) as speed_miles,
    sum(if(f.is_valid_for_speed, f.duration_minutes, 0)) / 60 as speed_hours,
    -- tips: only credit card trips have a recorded tip (problem 5)
    countif(f.is_tip_recorded)                              as card_trips,
    sum(if(f.is_tip_recorded, f.tip_amount, 0))             as card_tips,
    sum(if(f.is_tip_recorded, f.fare_amount, 0))            as card_fares
from {{ ref('fact_trips') }} as f
join {{ ref('dim_zone') }} as z
    on z.zone_key = f.pickup_zone_key
{% if is_incremental() %}
where f.pickup_date between {{ window_from() }} and {{ window_to() }}
{% endif %}
group by 1, 2, 3
