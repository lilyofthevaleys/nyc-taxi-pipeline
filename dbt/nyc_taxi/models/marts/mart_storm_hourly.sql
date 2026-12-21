{#
  Hour by hour around the storms, for the dashboard.
  Grain: one row per hour (all boroughs together).
  Fair comparison: each hour is compared with the same weekday AND the same hour of the day
  on normal days.
#}

with hourly as (

    select
        pickup_date,
        pickup_hour,
        sum(trips)                                   as trips,
        safe_divide(sum(speed_miles), sum(speed_hours)) as avg_speed_mph
    from {{ ref('agg_trips_hourly') }}
    group by 1, 2

),

days as (

    select date_key, day_of_week, storm_window_id, storm_window_name, is_holiday
    from {{ ref('mart_storm_daily') }}

),

hours as (

    select
        h.pickup_hour,
        h.pickup_date,
        extract(hour from h.pickup_hour)             as hour_of_day,
        d.day_of_week,
        d.storm_window_id,
        d.storm_window_name,
        d.is_holiday,
        h.trips,
        h.avg_speed_mph,
        w.snowfall_cm,
        w.snow_intensity
    from hourly as h
    join days as d
        on d.date_key = h.pickup_date
    left join {{ ref('dim_weather_hour') }} as w
        on w.weather_hour_key = h.pickup_hour

),

baseline as (

    select
        day_of_week,
        hour_of_day,
        avg(trips)                                   as baseline_trips,
        avg(avg_speed_mph)                           as baseline_speed_mph
    from hours
    where storm_window_id is null
      and not is_holiday
    group by 1, 2

)

select
    h.*,
    round(b.baseline_trips, 0)                       as baseline_trips,
    round(b.baseline_speed_mph, 2)                   as baseline_speed_mph,
    round(100 * safe_divide(h.trips - b.baseline_trips, b.baseline_trips), 1)
                                                     as trips_vs_baseline_pct,
    round(100 * safe_divide(h.avg_speed_mph - b.baseline_speed_mph, b.baseline_speed_mph), 1)
                                                     as speed_vs_baseline_pct
from hours as h
left join baseline as b
    using (day_of_week, hour_of_day)
