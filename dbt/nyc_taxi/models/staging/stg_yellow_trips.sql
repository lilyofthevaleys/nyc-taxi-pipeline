{{
  config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'pickup_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['pickup_location_id'],
    on_schema_change='fail'
  )
}}

{#
  One row per trip, cleaned and typed. The five data problems of the assignment are handled
  here; README section 7 explains each decision. A daily run only replaces the partitions
  (days) between from_date and to_date.
#}

with raw_rows as (

    select *
    from {{ source('raw', 'yellow_trips') }}
    -- Problem 1 (wrong dates): a trip belongs to the day it was picked up, whatever file it
    -- came in. Trips picked up outside January-February 2026 are left out.
    where _pickup_date between {{ period_start() }} and {{ period_end() }}
    {% if is_incremental() %}
      and _pickup_date between {{ window_from() }} and {{ window_to() }}
    {% endif %}

),

typed as (

    select
        cast(VendorID as int64)                         as vendor_id,
        -- the raw TIMESTAMP holds New York wall-clock time labelled as UTC:
        -- datetime() gives back the same wall-clock time, without a time zone
        datetime(tpep_pickup_datetime)                  as pickup_datetime,
        datetime(tpep_dropoff_datetime)                 as dropoff_datetime,
        _pickup_date                                    as pickup_date,
        cast(passenger_count as int64)                  as passenger_count,
        cast(trip_distance as float64)                  as trip_distance_miles,
        cast(RatecodeID as int64)                       as rate_code_id,
        store_and_fwd_flag,
        cast(PULocationID as int64)                     as pickup_location_id,
        cast(DOLocationID as int64)                     as dropoff_location_id,
        cast(payment_type as int64)                     as payment_type_id,
        -- money as NUMERIC, so adding +4.75 and -4.75 gives exactly 0
        cast(round(fare_amount, 2) as numeric)           as fare_amount,
        cast(round(extra, 2) as numeric)                 as extra_amount,
        cast(round(mta_tax, 2) as numeric)               as mta_tax,
        cast(round(tip_amount, 2) as numeric)            as tip_amount,
        cast(round(tolls_amount, 2) as numeric)          as tolls_amount,
        cast(round(improvement_surcharge, 2) as numeric) as improvement_surcharge,
        cast(round(congestion_surcharge, 2) as numeric)  as congestion_surcharge,
        cast(round(Airport_fee, 2) as numeric)           as airport_fee,
        cast(round(cbd_congestion_fee, 2) as numeric)    as cbd_congestion_fee,
        cast(round(total_amount, 2) as numeric)          as total_amount,
        _source_file                                    as source_file
    from raw_rows

),

-- Problem 2a: a row that is identical in every column is the same record twice: keep one.
deduplicated as (

    select *
    from typed
    where true  -- BigQuery wants a WHERE, GROUP BY or HAVING next to QUALIFY
    qualify row_number() over (
        partition by
            vendor_id, pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id,
            -- BigQuery can't partition by a FLOAT64, so the distance is compared as text
            passenger_count, cast(trip_distance_miles as string), rate_code_id, store_and_fwd_flag, payment_type_id,
            fare_amount, extra_amount, mta_tax, tip_amount, tolls_amount, improvement_surcharge,
            congestion_surcharge, airport_fee, cbd_congestion_fee, total_amount
        order by source_file
    ) = 1

),

-- Problem 2b: there is no trip ID. Vendor, pickup time, drop-off time and the two zones
-- identify one trip. When a trip has more than one row, the others are corrections: the same
-- amounts with a minus sign (a refund or a dispute) or an extra charge. Adding the rows up
-- gives what the trip really earned, and a refunded trip ends at 0.
trips as (

    select
        to_hex(md5(format('%t|%t|%t|%t|%t',
            vendor_id, pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id
        )))                                             as trip_key,
        vendor_id,
        pickup_datetime,
        dropoff_datetime,
        pickup_date,
        pickup_location_id,
        dropoff_location_id,
        max(passenger_count)                            as passenger_count,
        max(trip_distance_miles)                        as trip_distance_miles,
        max(rate_code_id)                               as rate_code_id,
        max(store_and_fwd_flag)                         as store_and_fwd_flag,
        -- the payment type of the original charge (the row with the highest total)
        array_agg(payment_type_id ignore nulls order by total_amount desc limit 1)[safe_offset(0)]
                                                        as payment_type_id,
        sum(fare_amount)                                as fare_amount,
        sum(extra_amount)                               as extra_amount,
        sum(mta_tax)                                    as mta_tax,
        sum(tip_amount)                                 as tip_amount,
        sum(tolls_amount)                               as tolls_amount,
        sum(improvement_surcharge)                      as improvement_surcharge,
        sum(congestion_surcharge)                       as congestion_surcharge,
        sum(airport_fee)                                as airport_fee,
        sum(cbd_congestion_fee)                         as cbd_congestion_fee,
        sum(total_amount)                               as total_amount,
        count(*)                                        as source_rows,
        countif(total_amount < 0)                       as correction_rows,
        min(source_file)                                as source_file
    from deduplicated
    group by
        vendor_id, pickup_datetime, dropoff_datetime, pickup_date,
        pickup_location_id, dropoff_location_id

),

measured as (

    select
        *,
        datetime_diff(dropoff_datetime, pickup_datetime, second) as duration_seconds,
        -- safe_divide: null instead of an error when the duration is 0
        safe_divide(
            trip_distance_miles,
            datetime_diff(dropoff_datetime, pickup_datetime, second) / 3600
        )                                               as raw_speed_mph
    from trips

),

flagged as (

    select
        *,
        -- Problem 3: a 0-mile or 30-second trip still happened and was paid for, so it counts
        -- for trips and revenue, but its speed would be nonsense: it is left out of speed only.
        coalesce(
            trip_distance_miles > 0
            and duration_seconds between {{ var('speed_min_seconds') }} and {{ var('speed_max_seconds') }}
            and raw_speed_mph between {{ var('speed_min_mph') }} and {{ var('speed_max_mph') }},
            false
        )                                               as is_valid_for_speed
    from measured

)

select
    trip_key,
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    pickup_date,
    pickup_location_id,
    dropoff_location_id,
    -- Problem 4: passenger_count is empty for Flex Fare trips (payment_type 0), and so are
    -- RatecodeID, store_and_fwd_flag and the surcharges. They are real, paid trips, so we keep
    -- them and leave passenger_count empty instead of guessing.
    passenger_count,
    passenger_count is null                             as is_passenger_count_missing,
    trip_distance_miles,
    rate_code_id,
    store_and_fwd_flag,
    payment_type_id,
    -- Problem 5: tip_amount is only recorded for credit card tips (data dictionary)
    coalesce(payment_type_id = 1, false)                as is_tip_recorded,
    fare_amount,
    extra_amount,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    total_amount,
    round(duration_seconds / 60, 2)                     as duration_minutes,
    is_valid_for_speed,
    if(is_valid_for_speed, round(raw_speed_mph, 2), null) as speed_mph,
    source_rows,
    correction_rows,
    source_file
from flagged
-- Problem 3: after adding up the corrections, a trip that earned nothing (refunded, or a
-- refund without its original) is not a real paid trip, and a trip can't end before it starts.
where total_amount > 0
  and dropoff_datetime >= pickup_datetime
