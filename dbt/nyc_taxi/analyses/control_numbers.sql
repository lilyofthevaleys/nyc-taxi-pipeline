-- README "Before you submit": the raw table against the control numbers of the assignment.
-- Run:  dbt show --select control_numbers
-- Expected after the backfill: 3,724,889 / 3,399,866 rows per file, 7,124,745 in the period.
select
    'rows in yellow_tripdata_2026-01.parquet' as check_name,
    countif(_source_file = 'yellow_tripdata_2026-01.parquet') as our_rows,
    3724889 as control_number
from {{ source('raw', 'yellow_trips') }}
union all
select
    'rows in yellow_tripdata_2026-02.parquet',
    countif(_source_file = 'yellow_tripdata_2026-02.parquet'),
    3399866
from {{ source('raw', 'yellow_trips') }}
union all
select
    'rows with a pickup date inside the period',
    countif(_pickup_date between {{ period_start() }} and {{ period_end() }}),
    7124745
from {{ source('raw', 'yellow_trips') }}
