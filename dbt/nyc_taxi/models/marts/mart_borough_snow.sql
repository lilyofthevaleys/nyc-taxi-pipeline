{#
  Our question 2 (uses the weather): when it snows, which borough loses the most taxi trips?

  Grain: one row per pickup borough and snow intensity.
  Fair comparison: every snowing hour is compared with the same weekday and the same hour of
  the day on normal days, in the same borough. Hours with 0 trips in a borough count as 0,
  so the borough x hour grid is built first.
#}

with boroughs as (

    select distinct borough
    from {{ ref('dim_zone') }}
    where is_known_zone

),

days as (

    select date_key, day_of_week, storm_window_id, is_holiday
    from {{ ref('mart_storm_daily') }}

),

grid as (

    -- every hour that has trip data x every borough
    select
        w.weather_hour_key                           as pickup_hour,
        w.hour_of_day,
        w.snow_intensity,
        w.is_snowing,
        d.day_of_week,
        d.storm_window_id,
        d.is_holiday,
        b.borough                                    as pickup_borough
    from {{ ref('dim_weather_hour') }} as w
    join days as d
        on d.date_key = w.weather_date
    cross join boroughs as b

),

hours as (

    select
        g.*,
        coalesce(a.trips, 0)                         as trips
    from grid as g
    left join {{ ref('agg_trips_hourly') }} as a
        on a.pickup_hour = g.pickup_hour
       and a.pickup_borough = g.pickup_borough

),

baseline as (

    select
        pickup_borough,
        day_of_week,
        hour_of_day,
        avg(trips)                                   as baseline_trips
    from hours
    where storm_window_id is null
      and not is_holiday
      and not is_snowing
    group by 1, 2, 3

)

select
    h.pickup_borough,
    h.snow_intensity,
    count(*)                                         as hours,
    sum(h.trips)                                     as trips,
    round(sum(b.baseline_trips), 0)                  as baseline_trips,
    round(100 * safe_divide(sum(h.trips) - sum(b.baseline_trips), sum(b.baseline_trips)), 1)
                                                     as trips_vs_baseline_pct
from hours as h
join baseline as b
    using (pickup_borough, day_of_week, hour_of_day)
where h.is_snowing
group by 1, 2
