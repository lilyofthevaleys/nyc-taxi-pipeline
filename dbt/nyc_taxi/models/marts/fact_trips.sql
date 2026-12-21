{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='trip_key',
    partition_by={'field': 'pickup_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['pickup_zone_key', 'weather_hour_key'],
    incremental_predicates=[
      "DBT_INTERNAL_DEST.pickup_date between " ~ window_from() ~ " and " ~ window_to()
    ],
    on_schema_change='fail'
  )
}}

{#
  Grain: one row per trip.
  Incremental: a daily run reads only the days between from_date and to_date from staging,
  and merges them on trip_key. A trip that is already there is updated, not added again,
  so running the same day twice gives the same table. incremental_predicates makes the
  merge look only at those days of the fact table instead of the whole table.
#}

select
    trip_key,
    -- foreign keys
    pickup_date,                                            -- -> dim_date.date_key
    datetime_trunc(pickup_datetime, hour) as weather_hour_key, -- -> dim_weather_hour
    pickup_location_id                  as pickup_zone_key,   -- -> dim_zone
    dropoff_location_id                 as dropoff_zone_key,  -- -> dim_zone
    payment_type_id                     as payment_type_key,  -- -> dim_payment_type
    -- trip details
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    extract(hour from pickup_datetime)  as pickup_hour,
    passenger_count,
    is_passenger_count_missing,
    rate_code_id,
    -- measures
    trip_distance_miles,
    duration_minutes,
    speed_mph,
    is_valid_for_speed,
    fare_amount,
    extra_amount,
    mta_tax,
    tip_amount,
    is_tip_recorded,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,
    cbd_congestion_fee,
    total_amount,
    source_rows,
    correction_rows
from {{ ref('stg_yellow_trips') }}
{% if is_incremental() %}
where pickup_date between {{ window_from() }} and {{ window_to() }}
{% endif %}
