{#
  Main question: what did each storm do to the number of trips, the speed and the revenue,
  and how many days did it take to get back to normal?

  Grain: one row per day that has trips.

  Fair comparison: every day is compared with the SAME WEEKDAY on normal days (a snowy
  Sunday with an average Sunday, not with an average day). Normal days are days that are
  not a holiday and not in a storm window (storm start to storm end + storm_window_days).
#}

with daily as (

    select
        pickup_date                                  as date_key,
        sum(trips)                                   as trips,
        sum(revenue)                                 as revenue,
        safe_divide(sum(speed_miles), sum(speed_hours)) as avg_speed_mph
    from {{ ref('agg_trips_hourly') }}
    group by 1

),

weather as (

    select
        weather_date                                 as date_key,
        sum(snowfall_cm)                             as snowfall_cm,
        sum(precipitation_mm)                        as precipitation_mm,
        max(snow_depth_cm)                           as max_snow_depth_cm,
        min(temperature_c)                           as min_temperature_c
    from {{ ref('dim_weather_hour') }}
    group by 1

),

storm_windows as (

    select
        storm_id,
        storm_name,
        start_date,
        end_date,
        date_add(end_date, interval {{ var('storm_window_days') }} day) as window_end
    from {{ ref('storm_events') }}

),

days as (

    select
        d.date_key,
        d.day_of_week,
        d.day_name,
        d.is_weekend,
        d.is_holiday,
        d.holiday_name,
        d.is_storm_day,
        w.storm_id                                   as storm_window_id,
        w.storm_name                                 as storm_window_name,
        date_diff(d.date_key, w.start_date, day)     as days_since_storm_start,
        daily.trips,
        daily.revenue,
        daily.avg_speed_mph,
        weather.snowfall_cm,
        weather.precipitation_mm,
        weather.max_snow_depth_cm,
        weather.min_temperature_c
    from {{ ref('dim_date') }} as d
    join daily
        on daily.date_key = d.date_key
    left join weather
        on weather.date_key = d.date_key
    left join storm_windows as w
        on d.date_key between w.start_date and w.window_end

),

baseline as (

    select
        day_of_week,
        avg(trips)                                   as baseline_trips,
        avg(revenue)                                 as baseline_revenue,
        avg(avg_speed_mph)                           as baseline_speed_mph,
        count(*)                                     as baseline_days
    from days
    where storm_window_id is null
      and not is_holiday
    group by 1

),

compared as (

    select
        days.*,
        round(b.baseline_trips, 0)                   as baseline_trips,
        round(b.baseline_revenue, 2)                 as baseline_revenue,
        round(b.baseline_speed_mph, 2)               as baseline_speed_mph,
        b.baseline_days,
        round(100 * safe_divide(days.trips - b.baseline_trips, b.baseline_trips), 1)
                                                     as trips_vs_baseline_pct,
        round(100 * safe_divide(days.avg_speed_mph - b.baseline_speed_mph, b.baseline_speed_mph), 1)
                                                     as speed_vs_baseline_pct,
        round(100 * safe_divide(cast(days.revenue as float64) - b.baseline_revenue, b.baseline_revenue), 1)
                                                     as revenue_vs_baseline_pct
    from days
    left join baseline as b
        using (day_of_week)

)

select
    *,
    abs(trips_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}
      and abs(speed_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}
      and abs(revenue_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}
                                                     as is_normal_day
from compared
