"""Load hourly weather from the Open-Meteo archive API into raw.weather_hourly.

One row per hour, with the values exactly as the API sent them (the `time` text included),
plus where and when we asked for them. A load deletes the days it is about to load first,
so running it twice gives the same table.
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from google.cloud import bigquery

from ingestion import bq as bqh
from ingestion import config

log = logging.getLogger(__name__)

SCHEMA = [
    bigquery.SchemaField("time", "STRING", description="hour start, New York time, as sent by the API"),
    bigquery.SchemaField("temperature_2m", "FLOAT64", description="°C"),
    bigquery.SchemaField("precipitation", "FLOAT64", description="mm, rain + snow as water"),
    bigquery.SchemaField("rain", "FLOAT64", description="mm"),
    bigquery.SchemaField("snowfall", "FLOAT64", description="cm"),
    bigquery.SchemaField("snow_depth", "FLOAT64", description="m"),
    bigquery.SchemaField("weather_code", "INT64", description="WMO code"),
    bigquery.SchemaField("wind_speed_10m", "FLOAT64", description="km/h"),
    bigquery.SchemaField("_weather_date", "DATE", description="the date part of time"),
    bigquery.SchemaField("_latitude", "FLOAT64", description="the point we asked for"),
    bigquery.SchemaField("_longitude", "FLOAT64"),
    bigquery.SchemaField("_timezone", "STRING"),
    bigquery.SchemaField("_hourly_units", "STRING", description="the API's units, as JSON"),
    bigquery.SchemaField("_loaded_at", "TIMESTAMP"),
]


def fetch(start: date, end: date) -> dict:
    params = {
        "latitude": config.WEATHER_LATITUDE,
        "longitude": config.WEATHER_LONGITUDE,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(config.WEATHER_HOURLY_VARIABLES),
        "timezone": config.WEATHER_TIMEZONE,
    }
    response = requests.get(config.WEATHER_URL, params=params, timeout=config.HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    return response.json()


def expected_hours(start: date, end: date) -> int:
    """Hours from start 00:00 to the day after end 00:00, New York time (23 or 25 on DST days)."""
    tz = ZoneInfo(config.WEATHER_TIMEZONE)
    begin = datetime(start.year, start.month, start.day, tzinfo=tz)
    after = end + timedelta(days=1)
    finish = datetime(after.year, after.month, after.day, tzinfo=tz)
    # convert to UTC first: Python ignores the offset when both times share a tzinfo
    utc = ZoneInfo("UTC")
    return int((finish.astimezone(utc) - begin.astimezone(utc)).total_seconds() // 3600)


def to_rows(payload: dict, loaded_at: datetime) -> list[dict]:
    hourly = payload["hourly"]
    units = json.dumps(payload.get("hourly_units", {}), ensure_ascii=False)
    rows = []
    for i, time_text in enumerate(hourly["time"]):
        row = {name: hourly[name][i] for name in config.WEATHER_HOURLY_VARIABLES}
        row["time"] = time_text
        row["_weather_date"] = time_text[:10]
        row["_latitude"] = config.WEATHER_LATITUDE
        row["_longitude"] = config.WEATHER_LONGITUDE
        row["_timezone"] = payload.get("timezone", config.WEATHER_TIMEZONE)
        row["_hourly_units"] = units
        row["_loaded_at"] = loaded_at.isoformat()
        rows.append(row)
    return rows


def check(rows: list[dict], start: date, end: date) -> None:
    """Stop before loading if the API sent too few hours or empty values."""
    expected = expected_hours(start, end)
    if len(rows) != expected:
        raise RuntimeError(f"weather {start}..{end}: got {len(rows)} hours, expected {expected}")
    missing = [r["time"] for r in rows if r["snowfall"] is None or r["temperature_2m"] is None]
    if missing:
        raise RuntimeError(f"weather {start}..{end}: no values yet for {missing[:5]} ...")


def is_loaded(bq: bigquery.Client, start: date, end: date) -> bool:
    """True when every hour of start..end is already in the raw weather table."""
    if not bqh.table_exists(bq, config.WEATHER_TABLE):
        return False
    rows = bqh.query(
        bq,
        f"select count(distinct time) as n from `{bqh.table_id(config.WEATHER_TABLE)}` "
        "where _weather_date between @start and @end",
        {"start": start, "end": end},
    )
    return rows[0]["n"] == expected_hours(start, end)


def load(bq: bigquery.Client, start: date, end: date) -> int:
    """Load the weather for start..end (both included). Returns the number of rows."""
    bqh.ensure_dataset(bq)
    payload = fetch(start, end)
    rows = to_rows(payload, bqh.now_utc())
    check(rows, start, end)

    table = bqh.table_id(config.WEATHER_TABLE)
    params = {"start": start, "end": end}
    if bqh.table_exists(bq, config.WEATHER_TABLE):
        bqh.query(bq, f"delete from `{table}` where _weather_date between @start and @end", params)

    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    bq.load_table_from_json(rows, table, job_config=job_config).result()

    rows_loaded = bqh.query(
        bq, f"select count(*) as n from `{table}` where _weather_date between @start and @end", params
    )[0]["n"]
    bqh.write_manifest(bq, "weather", "open-meteo archive", start, end, len(rows), rows_loaded)
    if rows_loaded != len(rows):
        raise RuntimeError(f"weather {start}..{end}: {len(rows)} rows received, {rows_loaded} in BigQuery")
    log.info("weather %s..%s: %s hours loaded", start, end, rows_loaded)
    return rows_loaded