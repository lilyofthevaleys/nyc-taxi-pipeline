-- The storm dates come from the assignment (seeds/storm_events.csv, used by dim_date).
-- Check them against the second source: every storm day we have weather for must have at
-- least 5 cm of snow. A row returned = a failed test.
select
    d.date_key,
    d.storm_name,
    sum(w.snowfall_cm) as snowfall_cm
from {{ ref('dim_date') }} as d
join {{ ref('dim_weather_hour') }} as w
    on w.weather_date = d.date_key
where d.is_storm_day
group by 1, 2
having sum(w.snowfall_cm) < 5
