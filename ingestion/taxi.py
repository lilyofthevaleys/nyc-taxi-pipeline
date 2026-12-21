"""Load the yellow taxi trips into the raw table, exactly as they are in the Parquet files.

The raw table `yellow_trips` has every column of the file, unchanged, plus three of ours:
  _source_file  which file the row came from
  _pickup_date  the date part of tpep_pickup_datetime (New York time); the table is
                partitioned by it, so a daily run only reads and replaces one day
  _loaded_at    when the row was loaded

Two kinds of load:
  load_first_month()  the whole first file, once
  load_day(day)       the rows of the second file for one day

Both delete the rows they are about to load first, so running them twice gives the same table.
"""

from __future__ import annotations

import io
import logging
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import requests
from google.cloud import bigquery

from ingestion import bq as bqh
from ingestion import config

log = logging.getLogger(__name__)

PICKUP = "tpep_pickup_datetime"


# --- download ----------------------------------------------------------------
def download(month: str) -> Path:
    """Download one month's Parquet file, unless we already have the complete file."""
    file_name = config.taxi_file_name(month)
    url = config.TAXI_URL.format(file_name=file_name)
    target = config.data_dir() / file_name

    head = requests.head(url, timeout=config.HTTP_TIMEOUT_SECONDS, allow_redirects=True)
    head.raise_for_status()
    expected_size = int(head.headers.get("Content-Length", 0))

    if target.exists() and target.stat().st_size == expected_size:
        log.info("%s already downloaded (%s bytes)", file_name, expected_size)
        return target

    log.info("downloading %s", url)
    partial = target.with_suffix(".part")
    with requests.get(url, stream=True, timeout=config.HTTP_TIMEOUT_SECONDS) as response:
        response.raise_for_status()
        with open(partial, "wb") as out:
            for chunk in response.iter_content(chunk_size=8 * 1024 * 1024):
                out.write(chunk)
    if expected_size and partial.stat().st_size != expected_size:
        raise RuntimeError(f"{file_name}: got {partial.stat().st_size} bytes, expected {expected_size}")
    partial.rename(target)
    return target


# --- which rows ----------------------------------------------------------------
def _midnight(day: date) -> pa.Scalar:
    # the file's timestamps have no time zone: they are New York wall-clock time
    return pa.scalar(datetime(day.year, day.month, day.day), type=pa.timestamp("us"))


def month_bounds(month: str) -> tuple[date, date]:
    """'2026-02' -> (2026-02-01, 2026-03-01): first day, and first day of the next month."""
    first = date.fromisoformat(f"{month}-01")
    next_first = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    return first, next_first


def day_filter(day: date) -> ds.Expression:
    """Rows whose pickup is on this day."""
    return (ds.field(PICKUP) >= _midnight(day)) & (ds.field(PICKUP) < _midnight(day + timedelta(days=1)))


def outside_month_filter(month: str) -> ds.Expression:
    """Rows of a month's file whose pickup is NOT in that month (late or wrong dates).

    They belong to no day of the daily load, so every daily run reloads them as well:
    that way they are in the raw table exactly once, whichever day runs first.
    """
    first, next_first = month_bounds(month)
    return (
        (ds.field(PICKUP) < _midnight(first))
        | (ds.field(PICKUP) >= _midnight(next_first))
        | ds.field(PICKUP).is_null()
    )


def read_rows(path: Path, row_filter: ds.Expression | None = None) -> pa.Table:
    return ds.dataset(path, format="parquet").to_table(filter=row_filter)


def add_metadata(table: pa.Table, source_file: str, loaded_at: datetime) -> pa.Table:
    pickup_date = pc.cast(table[PICKUP], pa.date32())
    n = table.num_rows
    table = table.append_column("_source_file", pa.array([source_file] * n, pa.string()))
    table = table.append_column("_pickup_date", pickup_date)
    table = table.append_column(
        "_loaded_at", pa.array([loaded_at] * n, pa.timestamp("us", tz="UTC"))
    )
    return table


# --- BigQuery ----------------------------------------------------------------
def _append(bq: bigquery.Client, table: pa.Table) -> None:
    """Append an Arrow table to raw.yellow_trips with a Parquet load job."""
    if table.num_rows == 0:
        return
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        # used only when the first load creates the table
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="_pickup_date"
        ),
        clustering_fields=["_source_file"],
    )
    job = bq.load_table_from_file(buffer, bqh.table_id(config.TRIPS_TABLE), job_config=job_config)
    job.result()
    log.info("loaded %s rows", f"{table.num_rows:,}")


def _count(bq: bigquery.Client, where: str, params: dict) -> int:
    rows = bqh.query(
        bq,
        f"select count(*) as n from `{bqh.table_id(config.TRIPS_TABLE)}` where {where}",
        params,
    )
    return rows[0]["n"]


def first_month_is_loaded(bq: bigquery.Client) -> bool:
    """True when the manifest says the whole first file is in the raw table."""
    if not bqh.table_exists(bq, config.MANIFEST_TABLE):
        return False
    file_name = config.taxi_file_name(config.FIRST_MONTH)
    rows = bqh.query(
        bq,
        f"""
        select count(*) as n from `{bqh.table_id(config.MANIFEST_TABLE)}`
        where source = 'taxi_month' and source_file = @file and rows_loaded = rows_in_source
        """,
        {"file": file_name},
    )
    return rows[0]["n"] > 0


def load_first_month(bq: bigquery.Client) -> int:
    """Load the whole first file. Returns the number of rows loaded."""
    bqh.ensure_raw_dataset(bq)
    path = download(config.FIRST_MONTH)
    file_name = path.name
    loaded_at = bqh.now_utc()

    if bqh.table_exists(bq, config.TRIPS_TABLE):
        bqh.query(
            bq,
            f"delete from `{bqh.table_id(config.TRIPS_TABLE)}` where _source_file = @file",
            {"file": file_name},
        )

    # one row group at a time, so the container never holds the whole month in memory
    parquet = pq.ParquetFile(path)
    rows_in_file = parquet.metadata.num_rows
    for i in range(parquet.num_row_groups):
        _append(bq, add_metadata(parquet.read_row_group(i), file_name, loaded_at))

    rows_loaded = _count(bq, "_source_file = @file", {"file": file_name})
    first, next_first = month_bounds(config.FIRST_MONTH)
    bqh.write_manifest(
        bq, "taxi_month", file_name, first, next_first - timedelta(days=1), rows_in_file, rows_loaded
    )
    if rows_loaded != rows_in_file:
        raise RuntimeError(f"{file_name}: {rows_in_file:,} rows in the file, {rows_loaded:,} in BigQuery")
    log.info("%s: %s rows in the file, %s in BigQuery", file_name, f"{rows_in_file:,}", f"{rows_loaded:,}")
    return rows_loaded


def load_day(bq: bigquery.Client, day: date) -> dict:
    """Load one day of the second file: its trips for `day`, plus the rows with dates
    outside the month. Returns the counts, so the Dag can show them."""
    month = config.SECOND_MONTH
    first, next_first = month_bounds(month)
    if not first <= day < next_first:
        raise ValueError(f"{day} is not in {month}: the daily load only covers the second month")

    bqh.ensure_raw_dataset(bq)
    path = download(month)
    file_name = path.name

    rows = read_rows(path, day_filter(day) | outside_month_filter(month))
    pickup_dates = pc.cast(rows[PICKUP], pa.date32())
    rows_for_day = pc.sum(pc.equal(pickup_dates, pa.scalar(day, pa.date32()))).as_py() or 0

    where = (
        "_source_file = @file and (_pickup_date = @day or _pickup_date is null "
        "or _pickup_date < @first or _pickup_date >= @next_first)"
    )
    params = {"file": file_name, "day": day, "first": first, "next_first": next_first}

    if bqh.table_exists(bq, config.TRIPS_TABLE):
        bqh.query(bq, f"delete from `{bqh.table_id(config.TRIPS_TABLE)}` where {where}", params)
    _append(bq, add_metadata(rows, file_name, bqh.now_utc()))

    rows_loaded = _count(bq, where, params)
    bqh.write_manifest(bq, "taxi_day", file_name, day, day, rows.num_rows, rows_loaded)
    if rows_loaded != rows.num_rows:
        raise RuntimeError(f"{file_name} {day}: {rows.num_rows:,} rows selected, {rows_loaded:,} in BigQuery")

    result = {
        "file": file_name,
        "day": day.isoformat(),
        "rows_for_day": rows_for_day,
        "rows_outside_month": rows.num_rows - rows_for_day,
        "rows_loaded": rows_loaded,
    }
    log.info("%s", result)
    return result
