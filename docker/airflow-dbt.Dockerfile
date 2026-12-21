# Airflow 3.0.1 with dbt, the same versions as the course labs (week-7, week-11).
FROM apache/airflow:3.0.1

# dbt needs git (dbt debug checks for it); installing system packages needs root
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*
USER airflow

# The loaders (ingestion/) run in Airflow's own Python. They need pyarrow to read the
# Parquet files and requests for the APIs. The constraints file keeps every package at
# the version Airflow 3.0.1 was tested with, so Airflow itself can't break.
RUN pip install --no-cache-dir \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.1/constraints-3.12.txt" \
        pyarrow requests google-cloud-bigquery pytest

# dbt gets its own virtual environment, so its packages can't clash with Airflow's.
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
        dbt-core==1.11.7 \
        dbt-bigquery==1.9.0 \
    && ln -s /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt
