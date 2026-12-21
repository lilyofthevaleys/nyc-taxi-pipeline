"""Load the taxi zone lookup (265 rows) into raw.taxi_zones, replacing the whole table."""

from __future__ import annotations

import io
import logging

import requests
from google.cloud import bigquery

from ingestion import bq as bqh
from ingestion import config

log = logging.getLogger(__name__)

EXPECTED_ROWS = 265

SCHEMA = [
    bigquery.SchemaField("LocationID", "INT64"),
    bigquery.SchemaField("Borough", "STRING"),
    bigquery.SchemaField("Zone", "STRING"),
    bigquery.SchemaField("service_zone", "STRING"),
]


def load(bq: bigquery.Client) -> int:
    bqh.ensure_raw_dataset(bq)
    response = requests.get(config.ZONES_URL, timeout=config.HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()

    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        # the lookup is small and complete: replacing it is the simplest way to stay idempotent
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    table = bqh.table_id(config.ZONES_TABLE)
    bq.load_table_from_file(io.BytesIO(response.content), table, job_config=job_config).result()

    rows_loaded = bq.get_table(table).num_rows
    bqh.write_manifest(bq, "zones", "taxi_zone_lookup.csv", None, None, EXPECTED_ROWS, rows_loaded)
    if rows_loaded != EXPECTED_ROWS:
        raise RuntimeError(f"taxi zones: expected {EXPECTED_ROWS} rows, got {rows_loaded}")
    log.info("taxi zones: %s rows", rows_loaded)
    return rows_loaded
