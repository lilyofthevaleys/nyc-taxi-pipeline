"""Small helpers around the BigQuery client."""

from __future__ import annotations

from datetime import datetime, timezone

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from ingestion import config


def client() -> bigquery.Client:
    # the key comes from GOOGLE_APPLICATION_CREDENTIALS
    return bigquery.Client(project=config.project_id(), location=config.location())


def table_id(table: str) -> str:
    return f"{config.project_id()}.{config.dataset()}.{table}"


def ensure_dataset(bq: bigquery.Client) -> None:
    """Use the dataset if it exists (a shared project gives you one); create it only in your own project."""
    name = f"{config.project_id()}.{config.dataset()}"
    try:
        bq.get_dataset(name)
    except NotFound:
        dataset = bigquery.Dataset(name)
        dataset.location = config.location()
        bq.create_dataset(dataset, exists_ok=True)


def table_exists(bq: bigquery.Client, table: str) -> bool:
    try:
        bq.get_table(table_id(table))
        return True
    except NotFound:
        return False


def query(bq: bigquery.Client, sql: str, params: dict | None = None) -> list[bigquery.Row]:
    """Run SQL with named parameters (@name) and return its rows.

    A parameter is a plain value, or a (type, value) pair when the value can be None.
    """
    query_params = []
    for name, value in (params or {}).items():
        if isinstance(value, tuple):
            kind, value = value
        elif isinstance(value, bool):
            kind = "BOOL"
        elif isinstance(value, int):
            kind = "INT64"
        elif isinstance(value, datetime):
            kind = "TIMESTAMP"
        elif hasattr(value, "isoformat"):
            kind = "DATE"
        else:
            kind = "STRING"
        query_params.append(bigquery.ScalarQueryParameter(name, kind, value))
    job = bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=query_params))
    return list(job.result())


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


MANIFEST_SCHEMA = [
    bigquery.SchemaField("source", "STRING", description="taxi_month, taxi_day, weather or zones"),
    bigquery.SchemaField("source_file", "STRING", description="file name or API"),
    bigquery.SchemaField("load_from", "DATE", description="first day this load covers"),
    bigquery.SchemaField("load_to", "DATE", description="last day this load covers"),
    bigquery.SchemaField("rows_in_source", "INT64", description="rows we received"),
    bigquery.SchemaField("rows_loaded", "INT64", description="rows counted in the raw table after the load"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]


def write_manifest(
    bq: bigquery.Client,
    source: str,
    source_file: str,
    load_from,
    load_to,
    rows_in_source: int,
    rows_loaded: int,
) -> None:
    """Record one load. A rerun replaces its own row, so the manifest never has duplicates."""
    if not table_exists(bq, config.MANIFEST_TABLE):
        table = bigquery.Table(table_id(config.MANIFEST_TABLE), schema=MANIFEST_SCHEMA)
        bq.create_table(table, exists_ok=True)
    manifest = table_id(config.MANIFEST_TABLE)
    query(
        bq,
        f"""
        delete from `{manifest}`
        where source = @source and source_file = @source_file
          and load_from is not distinct from @load_from
          and load_to is not distinct from @load_to;

        insert into `{manifest}` (source, source_file, load_from, load_to, rows_in_source, rows_loaded, loaded_at)
        values (@source, @source_file, @load_from, @load_to, @rows_in_source, @rows_loaded, @loaded_at);
        """,
        {
            "source": source,
            "source_file": source_file,
            "load_from": ("DATE", load_from),
            "load_to": ("DATE", load_to),
            "rows_in_source": rows_in_source,
            "rows_loaded": rows_loaded,
            "loaded_at": now_utc(),
        },
    )
