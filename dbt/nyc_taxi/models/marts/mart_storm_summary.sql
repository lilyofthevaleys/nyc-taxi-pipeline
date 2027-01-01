{#
  The answer to the main question, one row per storm.

  days_to_recover: days from the last storm day to the first later day that is normal
  again (trips, speed and revenue all within recovery_threshold_pct of the same weekday).
  days_to_recover_trips, _speed and _revenue: the same, but for one measure at a time.
  Empty if that didn't happen before the end of the data.
#}

with daily as (

    select * from {{ ref('mart_storm_daily') }}

),

storms as (

    select * from {{ ref('storm_events') }}

),

storm_days as (

    select
        s.storm_id,
        sum(d.snowfall_cm)                           as snowfall_cm,
        max(d.max_snow_depth_cm)                     as max_snow_depth_cm,
        sum(d.trips)                                 as trips,
        sum(d.baseline_trips)                        as baseline_trips,
        sum(d.revenue)                               as revenue,
        sum(d.baseline_revenue)                      as baseline_revenue,
        avg(d.speed_vs_baseline_pct)                 as speed_vs_baseline_pct,
        min(d.trips_vs_baseline_pct)                 as worst_day_trips_vs_baseline_pct
    from storms as s
    join daily as d
        on d.date_key between s.start_date and s.end_date
    group by 1

),

recovery as (

    select
        s.storm_id,
        min(if(d.is_normal_day, d.date_key, null))   as first_normal_date,
        min(if(abs(d.trips_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}, d.date_key, null))
                                                     as first_normal_trips_date,
        min(if(abs(d.speed_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}, d.date_key, null))
                                                     as first_normal_speed_date,
        min(if(abs(d.revenue_vs_baseline_pct) <= {{ var('recovery_threshold_pct') }}, d.date_key, null))
                                                     as first_normal_revenue_date,
        max(d.date_key)                              as last_date_with_data
    from storms as s
    join daily as d
        on d.date_key > s.end_date
    group by 1

)

select
    s.storm_id,
    s.storm_name,
    s.start_date,
    s.end_date,
    round(sd.snowfall_cm, 1)                         as snowfall_cm,
    sd.max_snow_depth_cm,
    sd.trips                                         as trips_on_storm_days,
    sd.baseline_trips                                as baseline_trips,
    round(100 * safe_divide(sd.trips - sd.baseline_trips, sd.baseline_trips), 1)
                                                     as trips_vs_baseline_pct,
    round(sd.speed_vs_baseline_pct, 1)               as speed_vs_baseline_pct,
    round(100 * safe_divide(cast(sd.revenue as float64) - sd.baseline_revenue, sd.baseline_revenue), 1)
                                                     as revenue_vs_baseline_pct,
    sd.worst_day_trips_vs_baseline_pct,
    r.first_normal_date,
    date_diff(r.first_normal_date, s.end_date, day)  as days_to_recover,
    date_diff(r.first_normal_trips_date, s.end_date, day)   as days_to_recover_trips,
    date_diff(r.first_normal_speed_date, s.end_date, day)   as days_to_recover_speed,
    date_diff(r.first_normal_revenue_date, s.end_date, day) as days_to_recover_revenue,
    r.last_date_with_data
from storms as s
left join storm_days as sd
    using (storm_id)
left join recovery as r
    using (storm_id)
