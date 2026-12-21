"""Check, without BigQuery, that the daily load covers every row of the file exactly once.

Run inside the Airflow container (it has the files and the libraries):
    docker compose run --rm airflow-scheduler python -m pytest /opt/project/tests -q
"""

from datetime import timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from ingestion import config, taxi


@pytest.fixture(scope="module")
def second_file():
    return taxi.download(config.SECOND_MONTH)


@pytest.fixture(scope="module")
def first_file():
    return taxi.download(config.FIRST_MONTH)


def test_month_bounds():
    assert taxi.month_bounds("2026-02") == (
        taxi.date(2026, 2, 1),
        taxi.date(2026, 3, 1),
    )
    assert taxi.month_bounds("2025-12")[1] == taxi.date(2026, 1, 1)


def test_files_match_control_numbers(first_file, second_file):
    for path in (first_file, second_file):
        rows = taxi.pq.ParquetFile(path).metadata.num_rows
        assert rows == config.CONTROL_ROWS_PER_FILE[path.name]


def test_days_plus_outside_rows_cover_the_whole_file(second_file):
    first, next_first = taxi.month_bounds(config.SECOND_MONTH)
    total = 0
    day = first
    while day < next_first:
        total += taxi.read_rows(second_file, taxi.day_filter(day)).num_rows
        day += timedelta(days=1)
    outside = taxi.read_rows(second_file, taxi.outside_month_filter(config.SECOND_MONTH)).num_rows
    assert total + outside == config.CONTROL_ROWS_PER_FILE[second_file.name]


def test_rows_in_period_match_control_number(first_file, second_file):
    in_period = 0
    for path in (first_file, second_file):
        dates = pc.cast(taxi.read_rows(path)[taxi.PICKUP], pa.date32())
        inside = pc.and_(
            pc.greater_equal(dates, pa.scalar(config.PERIOD_START, pa.date32())),
            pc.less_equal(dates, pa.scalar(config.PERIOD_END, pa.date32())),
        )
        in_period += pc.sum(inside).as_py()
    assert in_period == config.CONTROL_ROWS_IN_PERIOD


def test_metadata_columns(second_file):
    day = taxi.date(2026, 2, 15)
    table = taxi.add_metadata(
        taxi.read_rows(second_file, taxi.day_filter(day)), second_file.name, taxi.datetime(2027, 1, 1)
    )
    assert set(pc.unique(table["_pickup_date"]).to_pylist()) == {day}
    assert pc.unique(table["_source_file"]).to_pylist() == [second_file.name]
