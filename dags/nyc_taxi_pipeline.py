"""One Dag for the whole day: load the raw data, then build and test the warehouse with dbt.

Each run handles one day of the second month (February 2026), the day of its logical date
({{ ds }}). The first run also loads the whole first month (January 2026) once.

Backfill February (from the Airflow shell):
    airflow backfill create --dag-id nyc_taxi_pipeline \
        --from-date 2026-02-01 --to-date 2026-02-28 --max-active-runs 1

Run one day again: open that run in the grid, click Clear, keep "downstream", confirm.
"""

from __future__ import annotations

import os
from datetime import date, timedelta

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

DBT_PROJECT = "/opt/project/dbt/nyc_taxi"

default_args = {
    # a network blip or a busy BigQuery table gets one more try; a real bug still fails
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=2),
}


def dbt_task(task_id: str, command: str, indirect_selection: str = "cautious") -> BashOperator:
    """A BashOperator that runs one dbt command for this run's days.

    --vars from_date/to_date: which days the incremental models rebuild.
        from_date comes from load_first_month: the first day of the period on the run that
        loaded January, otherwise the day before {{ ds }} (late rows, see the README).
    --indirect-selection cautious: run a test only when every model it reads is selected,
        so e.g. the fact's relationship tests don't run before the fact exists.
    --target-path: every task writes dbt's files to its own folder.
    """
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"dbt {command} "
            "--vars \"{from_date: '$FROM_DATE', to_date: '$TO_DATE'}\" "
            f"--indirect-selection {indirect_selection} "
            f"--target-path target/{task_id}"
        ),
        env={
            "FROM_DATE": "{{ ti.xcom_pull(task_ids='load_first_month') }}",
            "TO_DATE": "{{ ds }}",
        },
        append_env=True,
        cwd=DBT_PROJECT,
        # two runs must never rebuild the same dbt tables at the same time
        max_active_tis_per_dag=1,
    )


with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC yellow taxi + hourly weather (package 2): raw -> dbt staging -> star schema -> marts",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 2, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 2, 28, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["nyc-taxi", "package-2"],
    doc_md=__doc__,
) as dag:

    @task
    def load_taxi_zones() -> int:
        from ingestion import bq, zones

        return zones.load(bq.client())

    # only one run at a time may check and load January
    @task(max_active_tis_per_dag=1)
    def load_first_month(ds: str | None = None) -> str:
        """Load January (taxi file + weather) if it isn't loaded yet.

        Returns the first day dbt has to rebuild in this run.
        """
        from ingestion import bq, config, taxi, weather

        client = bq.client()
        first, next_first = taxi.month_bounds(config.FIRST_MONTH)
        last = next_first - timedelta(days=1)

        # check both sources: a run can fail after the taxi file but before the weather
        taxi_loaded = taxi.first_month_is_loaded(client)
        weather_loaded = weather.is_loaded(client, first, last)
        if taxi_loaded and weather_loaded:
            print("January is already loaded: nothing to do")
            return (date.fromisoformat(ds) - timedelta(days=1)).isoformat()

        if not taxi_loaded:
            taxi.load_first_month(client)
        if not weather_loaded:
            weather.load(client, first, last)
        # dbt must now build the whole period, not only this run's days
        return config.PERIOD_START.isoformat()

    @task
    def load_taxi_day(ds: str | None = None) -> dict:
        from ingestion import bq, taxi

        return taxi.load_day(bq.client(), date.fromisoformat(ds))

    @task
    def load_weather_day(ds: str | None = None) -> int:
        from ingestion import bq, weather

        day = date.fromisoformat(ds)
        return weather.load(bq.client(), day, day)

    # seeds are small CSV files (storms, holidays, payment types): reloading them is cheap
    dbt_seed = dbt_task("dbt_seed", "build --select resource_type:seed")
    build_staging = dbt_task("build_staging", "build --select staging")
    build_dimensions = dbt_task("build_dimensions", "build --select dim_date dim_zone dim_weather_hour dim_payment_type")
    # eager: also run the tests that read the fact AND a dimension (relationships)
    build_fact = dbt_task("build_fact_trips", "build --select fact_trips", indirect_selection="eager")
    build_marts = dbt_task("build_marts", "build --select agg_trips_hourly+", indirect_selection="eager")

    @task
    def report(ds: str | None = None, ti=None) -> dict:
        """Print the counts that prove the run worked; run a day twice and compare them."""
        from ingestion import bq, config

        client = bq.client()
        project, dataset = config.project_id(), config.dataset()
        trips, fact = f"{project}.{dataset}.{config.TRIPS_TABLE}", f"{project}.{dataset}.fact_trips"
        row = bq.query(
            client,
            f"""
            select
              (select count(*) from `{trips}`) as raw_rows_total,
              (select count(*) from `{trips}`
                 where _pickup_date between @start and @end) as raw_rows_in_period,
              (select count(*) from `{trips}` where _pickup_date = @day) as raw_rows_day,
              (select count(*) from `{fact}`) as fact_rows_total,
              (select count(*) from `{fact}` where pickup_date = @day) as fact_rows_day
            """,
            {"start": config.PERIOD_START, "end": config.PERIOD_END, "day": date.fromisoformat(ds)},
        )[0]
        result = dict(row.items())
        result["load"] = ti.xcom_pull(task_ids="load_taxi_day")
        result["control_rows_in_period"] = config.CONTROL_ROWS_IN_PERIOD
        for key, value in result.items():
            print(f"{key:>24}: {value}")
        if result["raw_rows_in_period"] == config.CONTROL_ROWS_IN_PERIOD:
            print("raw table matches the control number")
        return result

    zones = load_taxi_zones()
    first_month = load_first_month()
    taxi_day = load_taxi_day()
    weather_day = load_weather_day()

    first_month >> [taxi_day, weather_day]
    [zones, taxi_day, weather_day] >> dbt_seed
    dbt_seed >> build_staging >> build_dimensions >> build_fact >> build_marts >> report()