-- The numbers behind README section 7 ("Data problems"), counted on our own raw table.
-- Run:  dbt show --select data_problems --limit 50
with raw as (
    select * from {{ source('raw', 'yellow_trips') }}
),

keys as (
    select
        VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID,
        count(*) as rows_per_key,
        countif(total_amount < 0) as negative_rows,
        sum(total_amount) as net_total
    from raw
    where _pickup_date between {{ period_start() }} and {{ period_end() }}
    group by 1, 2, 3, 4, 5
)

select '1 dates: rows with a pickup outside the period' as problem,
       countif(_pickup_date not between {{ period_start() }} and {{ period_end() }}) as n
from raw
union all
select '1 dates: rows of the Feb file picked up in January',
       countif(_source_file like '%2026-02%' and _pickup_date < date('2026-02-01'))
from raw
union all
select '1 dates: rows of the Jan file picked up in February',
       countif(_source_file like '%2026-01%' and _pickup_date >= date('2026-02-01'))
from raw
union all
select '2 key: keys with more than one row', countif(rows_per_key > 1) from keys
union all
select '2 key: ... of which a + and - pair that adds up to 0',
       countif(rows_per_key = 2 and negative_rows = 1 and abs(net_total) < 0.001) from keys
union all
select '2 key: ... of which no negative row', countif(rows_per_key > 1 and negative_rows = 0) from keys
union all
select '3 amounts: rows with total_amount < 0', countif(total_amount < 0) from raw
union all
select '3 amounts: rows with trip_distance = 0', countif(trip_distance = 0) from raw
union all
select '3 amounts: rows that end before they start',
       countif(tpep_dropoff_datetime < tpep_pickup_datetime) from raw
union all
select '4 passengers: rows with passenger_count missing', countif(passenger_count is null) from raw
union all
select '4 passengers: ... of which payment_type = 0 (Flex Fare)',
       countif(passenger_count is null and payment_type = 0) from raw
union all
select '5 tips: rows with tip_amount > 0 and payment_type = 2 (cash)',
       countif(tip_amount > 0 and payment_type = 2) from raw
union all
select '5 tips: rows with tip_amount > 0 and payment_type = 1 (card)',
       countif(tip_amount > 0 and payment_type = 1) from raw
union all
select 'result: raw rows in the period', countif(_pickup_date between {{ period_start() }} and {{ period_end() }}) from raw
union all
select 'result: trips in fact_trips', count(*) from {{ ref('fact_trips') }}
