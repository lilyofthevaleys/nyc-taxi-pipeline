-- The numbers for README section 9 ("Answers"). Every number in the README comes from here.
-- Run:  dbt show --select answers --limit 100
with tips_by_hour as (

    -- one row per hour of the day that has both snowing and dry card trips
    select
        hour_of_day,
        sum(if(is_snowing, card_trips, 0))  as snow_trips,
        safe_divide(sum(if(is_snowing, card_tips, 0)), sum(if(is_snowing, card_fares, 0)))         as snow_share,
        safe_divide(sum(if(not is_snowing, card_tips, 0)), sum(if(not is_snowing, card_fares, 0))) as dry_share
    from {{ ref('mart_tips_by_snow') }}
    group by hour_of_day
    having sum(if(is_snowing, card_fares, 0)) > 0
       and sum(if(not is_snowing, card_fares, 0)) > 0

)

select
    'main' as question,
    storm_name as item,
    format('trips %+.1f%%, speed %+.1f%%, revenue %+.1f%%, worst day %+.1f%%, back to normal after %s day(s) (first normal day %s); trips alone %s, speed alone %s, revenue alone %s day(s)',
        trips_vs_baseline_pct, speed_vs_baseline_pct, revenue_vs_baseline_pct,
        worst_day_trips_vs_baseline_pct,
        coalesce(cast(days_to_recover as string), 'not within the data'),
        coalesce(cast(first_normal_date as string), '-'),
        coalesce(cast(days_to_recover_trips as string), '-'),
        coalesce(cast(days_to_recover_speed as string), '-'),
        coalesce(cast(days_to_recover_revenue as string), '-')) as answer
from {{ ref('mart_storm_summary') }}

union all

select
    'q2 borough',
    concat(pickup_borough, ' / ', snow_intensity),
    format('%d snowing hours, trips %+.1f%% vs same weekday and hour', hours, trips_vs_baseline_pct)
from {{ ref('mart_borough_snow') }}

union all

select
    'q3 tips',
    if(is_snowing, 'snowing', 'not snowing'),
    format('%d card trips, tip = %.2f%% of the fare',
        sum(card_trips),
        100 * safe_divide(sum(card_tips), sum(card_fares)))
from {{ ref('mart_tips_by_snow') }}
group by is_snowing

union all

-- the fair comparison: both sides get the same mix of hours (weighted by the snowing card trips)
select
    'q3 tips',
    'same hour comparison',
    format('snowing %.2f%% vs dry %.2f%% of the fare, difference %+.2f points over %d hours of the day',
        100 * safe_divide(sum(snow_share * snow_trips), sum(snow_trips)),
        100 * safe_divide(sum(dry_share * snow_trips), sum(snow_trips)),
        100 * safe_divide(sum((snow_share - dry_share) * snow_trips), sum(snow_trips)),
        count(*))
from tips_by_hour

order by 1, 2