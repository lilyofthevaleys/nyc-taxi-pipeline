-- For the days this run rebuilt, the fact must have exactly the trips of staging:
-- no trip lost, none counted twice. A row returned = a failed test.
with staging as (
    select pickup_date, count(*) as trips
    from {{ ref('stg_yellow_trips') }}
    where pickup_date between {{ window_from() }} and {{ window_to() }}
    group by 1
),

fact as (
    select pickup_date, count(*) as trips
    from {{ ref('fact_trips') }}
    where pickup_date between {{ window_from() }} and {{ window_to() }}
    group by 1
)

select
    pickup_date,
    staging.trips as staging_trips,
    fact.trips as fact_trips
from staging
full outer join fact using (pickup_date)
where staging.trips is distinct from fact.trips
