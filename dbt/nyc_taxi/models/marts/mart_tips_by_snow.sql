{#
  Our question 3 (uses the weather): do riders who pay by card tip a bigger share of the fare
  when it is snowing?

  Grain: one row per hour of the day and snowing / not snowing.
  Only credit card trips: tip_amount isn't recorded for cash and the other payment types
  (problem 5), so including them would make every average tip too low.
  Fair comparison: snowing and dry hours are compared at the same hour of the day.
#}

select
    w.hour_of_day,
    w.is_snowing,
    sum(a.card_trips)                                as card_trips,
    sum(a.card_tips)                                 as card_tips,
    sum(a.card_fares)                                as card_fares,
    round(100 * safe_divide(sum(a.card_tips), sum(a.card_fares)), 2) as tip_pct_of_fare
from {{ ref('agg_trips_hourly') }} as a
join {{ ref('dim_weather_hour') }} as w
    on w.weather_hour_key = a.pickup_hour
group by 1, 2
