-- Every day we have weather for must have 24 hours (no daylight saving change in Jan-Feb).
-- A row returned = a failed test.
select
    weather_date,
    count(*) as hours
from {{ ref('stg_weather_hourly') }}
group by 1
having count(*) != 24
