-- "Running the same day twice doesn't change the number of rows."
-- Run this, Clear one day in Airflow (with downstream), wait for it to finish, run it again:
-- every number must be the same.
--   dbt show --select rerun_check --vars "{check_date: '2026-02-15'}"
select
    (select count(*) from {{ source('raw', 'yellow_trips') }}) as raw_rows,
    (select count(*) from {{ source('raw', 'yellow_trips') }}
        where _pickup_date = date('{{ var("check_date", "2026-02-15") }}')) as raw_rows_that_day,
    (select count(*) from {{ ref('stg_yellow_trips') }}) as staging_rows,
    (select count(*) from {{ ref('fact_trips') }}) as fact_rows,
    (select count(*) from {{ ref('fact_trips') }}
        where pickup_date = date('{{ var("check_date", "2026-02-15") }}')) as fact_rows_that_day,
    (select count(*) from {{ ref('agg_trips_hourly') }}) as agg_rows,
    (select count(*) from {{ source('raw', 'weather_hourly') }}) as weather_rows
