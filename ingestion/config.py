"""Settings for the loaders.

Package 2: January and February 2026, with hourly weather as the second source.
Everything that depends on your Google Cloud project comes from environment variables
(.env), never from this file.
"""

import os
from datetime import date
from pathlib import Path

# --- our package -------------------------------------------------------------
FIRST_MONTH = "2026-01"   # loaded once, as a whole file
SECOND_MONTH = "2026-02"  # loaded day by day
PERIOD_START = date(2026, 1, 1)
PERIOD_END = date(2026, 2, 28)

# Control numbers from the assignment, counted by the lecturers on 15 December 2026
CONTROL_ROWS_PER_FILE = {
    "yellow_tripdata_2026-01.parquet": 3_724_889,
    "yellow_tripdata_2026-02.parquet": 3_399_866,
}
CONTROL_ROWS_IN_PERIOD = 7_124_745

# --- sources -----------------------------------------------------------------
TAXI_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/{file_name}"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
# Central Park, the same point as in the assignment
WEATHER_LATITUDE = 40.7794
WEATHER_LONGITUDE = -73.9692
# the taxi times are New York time, so the weather must be too (the API uses GMT otherwise)
WEATHER_TIMEZONE = "America/New_York"
WEATHER_HOURLY_VARIABLES = [
    "temperature_2m",
    "precipitation",
    "rain",
    "snowfall",
    "snow_depth",
    "weather_code",
    "wind_speed_10m",
]

HTTP_TIMEOUT_SECONDS = 120

# --- raw table names ---------------------------------------------------------
# every table lives in the one dataset from BQ_DATASET (raw, staging and marts together),
# so the raw tables carry a raw_ prefix
TRIPS_TABLE = "raw_yellow_trips"
ZONES_TABLE = "raw_taxi_zones"
WEATHER_TABLE = "raw_weather_hourly"
MANIFEST_TABLE = "raw_load_manifest"


def taxi_file_name(month: str) -> str:
    """'2026-01' -> 'yellow_tripdata_2026-01.parquet'"""
    return f"yellow_tripdata_{month}.parquet"


# --- from the environment (.env) --------------------------------------------
def project_id() -> str:
    value = os.environ.get("GCP_PROJECT_ID", "")
    if not value or value == "your-gcp-project-id":
        raise RuntimeError("GCP_PROJECT_ID is not set: copy .env.example to .env and fill it in")
    return value


def location() -> str:
    value = os.environ.get("BQ_LOCATION", "")
    if not value:
        raise RuntimeError("BQ_LOCATION is not set: copy .env.example to .env and fill it in")
    return value


def dataset() -> str:
    """The one dataset that holds every table: raw, staging and marts."""
    value = os.environ.get("BQ_DATASET", "")
    if not value or value == "your_dataset":
        raise RuntimeError("BQ_DATASET is not set: copy .env.example to .env and fill it in")
    return value


def data_dir() -> Path:
    path = Path(os.environ.get("TAXI_DATA_DIR", "data"))
    path.mkdir(parents=True, exist_ok=True)
    return path
