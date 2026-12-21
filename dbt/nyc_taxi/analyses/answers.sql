-- The numbers for README section 9 ("Answers"). Every number in the README comes from here.
-- Run:  dbt show --select answers --limit 100
select
    'main' as question,
    storm_name as item,
    format('trips %+.1f%%, speed %+.1f%%, revenue %+.1f%%, worst day %+.1f%%, back to normal after %s day(s) (first normal day %s)',
        trips_vs_baseline_pct, speed_vs_baseline_pct, revenue_vs_baseline_pct,
        worst_day_trips_vs_baseline_pct,
        coalesce(cast(days_to_recover as string), 'not within the data'),
        coalesce(cast(first_normal_date as string), '-')) as answer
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

order by 1, 2
