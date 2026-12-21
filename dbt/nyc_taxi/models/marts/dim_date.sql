{# One row per day of the period, with the weekday, holidays and storms. #}

with days as (

    select calendar_day as date_key
    from unnest(generate_date_array({{ period_start() }}, {{ period_end() }})) as calendar_day

)

select
    d.date_key,
    extract(year from d.date_key)                       as year,
    extract(month from d.date_key)                      as month,
    format_date('%B', d.date_key)                       as month_name,
    extract(day from d.date_key)                        as day_of_month,
    -- 1 = Monday ... 7 = Sunday
    mod(extract(dayofweek from d.date_key) + 5, 7) + 1  as day_of_week,
    format_date('%A', d.date_key)                       as day_name,
    extract(dayofweek from d.date_key) in (1, 7)        as is_weekend,
    h.holiday_date is not null                          as is_holiday,
    h.holiday_name,
    s.storm_id is not null                              as is_storm_day,
    s.storm_id,
    s.storm_name
from days as d
left join {{ ref('us_holidays') }} as h
    on h.holiday_date = d.date_key
left join {{ ref('storm_events') }} as s
    on d.date_key between s.start_date and s.end_date
