# 1. NYC Taxi Data Pipeline: what snowstorms do to yellow taxis

**Data Engineering final project (ALP), Universitas Ciputra, 2026/1**
**Package 2:** January–February 2026, second source **B. Hourly weather** (Open-Meteo)

| Member | GitHub | Main part |
|--------|--------|-----------|
| Charlene Athena | [@lilyofthevaleys](https://github.com/lilyofthevaleys) | Docker setup, dashboard, README, checks before submission |
| Putu Diahloka Mahaputri | [@diahloka](https://github.com/diahloka) | Ingestion, raw layer, dbt staging |
| Cecilia Leo | [@leocecil](https://github.com/leocecil) | Marts, incremental models, Airflow DAG, backfill |
| Ethan Cannavaro Lauda | [@HimawariNIJI](https://github.com/HimawariNIJI) | Fresh-clone reproducibility test, environment configuration, Windows setup docs, recovery days per measure, mart tests |

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph sources[Sources]
        T[TLC yellow taxi<br/>Parquet, 1 file per month]
        Z[taxi_zone_lookup.csv]
        W[Open-Meteo archive API<br/>hourly weather]
    end

    subgraph airflow[Airflow 3.0.1 in Docker: Dag nyc_taxi_pipeline, 1 run = 1 day]
        L1[load_first_month<br/>January, once]
        L2[load_taxi_day<br/>1 February day]
        L3[load_weather_day]
        L4[load_taxi_zones]
        D[dbt build<br/>seed → staging → dimensions → fact → marts]
        R[report]
    end

    subgraph bq[BigQuery]
        RAW[(raw_* tables<br/>raw, as received)]
        STG[(stg_* models<br/>clean, typed, tested)]
        MART[(dim_*, fact_*, agg_*, mart_*<br/>star schema + marts)]
    end

    MB[Metabase in Docker<br/>dashboard]

    T --> L1 & L2
    W --> L1 & L3
    Z --> L4
    L1 & L2 & L3 & L4 --> RAW
    RAW --> D --> STG --> MART
    D --> R
    MART --> MB
```

| Stage | What we built | Tool | Where |
|-------|---------------|------|-------|
| 1. Source and ingestion | trips (Parquet), zones (CSV), weather (API), one day at a time | Python, Airflow | [`ingestion/`](ingestion), [`dags/nyc_taxi_pipeline.py`](dags/nyc_taxi_pipeline.py) |
| 2. Storage: raw | raw tables exactly as received, plus `_source_file`, `_pickup_date`, `_loaded_at`; trips partitioned by pickup date | BigQuery | tables `raw_*` in the dataset from `BQ_DATASET` |
| 3. Transformation | cleaned, typed and tested staging models; the five data problems | dbt | [`dbt/nyc_taxi/models/staging/`](dbt/nyc_taxi/models/staging) |
| 4. Serving | star schema with incremental `fact_trips`, 4 dimensions, 1 aggregate, 5 marts | dbt | [`dbt/nyc_taxi/models/marts/`](dbt/nyc_taxi/models/marts) |
| 5. Orchestration | one Dag for the whole day, daily schedule, backfill of February | Airflow | [`dags/`](dags) |
| 6. Visualization | dashboard with 8 charts (1–4, 5a, 5b, 6, 7), created automatically | Metabase | [`metabase/`](metabase) |

Airflow, dbt and Metabase all run in Docker ([`docker-compose.yml`](docker-compose.yml)). dbt runs inside the
Airflow image, in its own virtual environment, as in the week-11 lab.

## 3. The questions we answer

1. **Main question (package 2):** Two snowstorms hit the city, on 25 January and 22–23 February 2026.
   What did each storm do to the number of trips, the speed and the revenue, and how many days did it
   take to get back to normal?
2. **Our question 2 (uses the weather):** When it snows, which borough loses the most taxi trips,
   compared with the same weekday and hour on normal, dry days?
3. **Our question 3 (uses the weather):** Do riders who pay by card tip a bigger share of the fare when
   it is snowing, at the same hour of the day?

**What "normal" means.** Every comparison is with the *same weekday* (daily numbers) or the *same weekday
and hour* (hourly numbers) on normal days: days that are not a US holiday (1 Jan, 19 Jan, 16 Feb) and not
in a storm window (a storm day up to 7 days after it). A day is *back to normal* when trips, speed and
revenue are all within 10 % of that baseline. All three settings are dbt variables in
[`dbt_project.yml`](dbt/nyc_taxi/dbt_project.yml).

## 4. Data

### Source 1: NYC TLC yellow taxi trips

| File | Rows | Link |
|------|------|------|
| `yellow_tripdata_2026-01.parquet` | 3,724,889 | https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-01.parquet |
| `yellow_tripdata_2026-02.parquet` | 3,399,866 | https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-02.parquet |
| `taxi_zone_lookup.csv` | 265 | https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv |

Column meanings: [TLC data dictionary for yellow taxis](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).
The pipeline downloads the files itself; they are never committed.

### Source 2: Open-Meteo historical weather (hourly)

`https://archive-api.open-meteo.com/v1/archive` for Central Park (40.7794, −73.9692), one call per day
(one call for all of January on the first run), with `temperature_2m, precipitation, rain, snowfall,
snow_depth, weather_code, wind_speed_10m` and `timezone=America/New_York`, because the taxi times are New
York time. No key needed.

### Star schema

```mermaid
erDiagram
    fact_trips }o--|| dim_date : "pickup_date = date_key"
    fact_trips }o--|| dim_weather_hour : "weather_hour_key"
    fact_trips }o--|| dim_zone : "pickup_zone_key"
    fact_trips }o--|| dim_zone : "dropoff_zone_key"
    fact_trips }o--|| dim_payment_type : "payment_type_key"

    fact_trips {
        string trip_key PK "md5 of vendor, pickup, drop-off, 2 zones"
        date pickup_date FK "partition"
        datetime weather_hour_key FK "pickup hour"
        int pickup_zone_key FK
        int dropoff_zone_key FK
        int payment_type_key FK
        float trip_distance_miles
        float duration_minutes
        float speed_mph
        numeric fare_amount
        numeric tip_amount
        numeric total_amount
    }
    dim_date {
        date date_key PK
        int day_of_week
        bool is_holiday
        bool is_storm_day
        string storm_name
    }
    dim_weather_hour {
        datetime weather_hour_key PK
        float temperature_c
        float snowfall_cm
        float snow_depth_cm
        string snow_intensity
    }
    dim_zone {
        int zone_key PK
        string borough
        string zone_name
    }
    dim_payment_type {
        int payment_type_key PK
        string payment_type_name
        bool is_tip_recorded
    }
```

- **Grain of `fact_trips`:** one row per trip. Incremental (`merge` on `trip_key`), partitioned by `pickup_date`.
- **The two sources meet** in `dim_weather_hour`: each trip points to the weather of the hour it was picked up.
- **Seeds:** `storm_events.csv` (the two storms), `us_holidays.csv`, `payment_types.csv` (data dictionary codes).

### Serving layer: aggregate and five marts

The serving layer is built on top of the star schema. `agg_trips_hourly` groups trips by
pickup hour and borough. It is also incremental: it uses `insert_overwrite` to replace
the affected day partitions. The marts read this smaller aggregate instead of repeatedly
scanning millions of rows in `fact_trips`.

| Mart | Grain / purpose |
|------|-----------------|
| `mart_storm_daily` | One row per day. Compares daily trips, revenue and speed with the baseline for the same weekday, and includes snowfall and percentage changes. |
| `mart_storm_summary` | One row per storm. Summarizes changes in trips, speed and revenue, including the number of days needed to recover. |
| `mart_storm_hourly` | Hourly comparison with the same weekday and hour on normal days. |
| `mart_borough_snow` | Compares the reduction in taxi trips across boroughs during snowfall. |
| `mart_tips_by_snow` | Compares credit-card tips as a share of fare during snowy and dry hours, by hour of day. |

How the baseline and "back to normal" are defined is explained in section 3.

## 5. How to run it, from `git clone` to the dashboard

**You need:** Docker Desktop with at least 6 GB of memory for Docker (Settings → Resources), git, and a
Google Cloud project with **billing linked** (incremental models and `DELETE` don't work without it), or a
dataset in your lecturer's shared project. Every table (raw, staging, marts) goes into **one dataset**, the one in
`BQ_DATASET`: the raw tables are named `raw_*`, the staging models `stg_*`, the star schema `dim_*` and `fact_*`.

**Windows:** with WSL 2, Docker's memory limit is set in `%UserProfile%\.wslconfig`, not in Settings:
```ini
[wsl2]
memory=6GB
swap=6GB
```
Run `wsl --shutdown` and start Docker Desktop again. On a laptop with 8 GB of RAM, `memory=5GB` worked
with Metabase stopped during the backfill (`docker compose stop metabase`, then `start` afterwards).

1. **Clone**
   ```bash
   git clone https://github.com/lilyofthevaleys/nyc-taxi-pipeline.git
   cd nyc-taxi-pipeline
   ```
2. **Service account key.** Put the JSON key in **`keys/`** (details in [`keys/README.md`](keys/README.md)).
   This folder is in `.gitignore`. In your own project, create a service account with the roles
   **BigQuery Data Editor** and **BigQuery Job User** and save its key as `keys/service-account.json`. With a key
   from your lecturer (e.g. `alp_g2.json`), keep its name and set `GCP_KEY_FILE` in step 3.
3. **Settings**
   ```bash
   cp .env.example .env
   ```
   Open `.env` and set **`GCP_PROJECT_ID`** (your project ID), **`BQ_DATASET`** (the dataset for every
   table), **`GCP_KEY_FILE`** (the key's file name in `keys/`) and **`METABASE_ADMIN_PASSWORD`** (any
   password you choose for the dashboard). Everything else can stay. If you want
   another region, change `BQ_LOCATION` (`.env.example` uses `asia-southeast2`). On Linux also set `AIRFLOW_UID` to the
   output of `id -u`.
4. **Start everything**
   ```bash
   docker compose up -d --build
   ```
   The first build takes 3–5 minutes. Then check that the services are running:
   ```bash
   docker compose ps -a
   ```
   `airflow-db`, `metabase-db`, `metabase` and the three Airflow services must be `(healthy)`;
   `airflow-init` and `metabase-setup` run once and exit (`Exited (0)`). `docker compose logs metabase-setup`
   ends with the link to the dashboard.
5. **Check the connection to BigQuery** (optional but quick):
   ```bash
   docker compose exec airflow-scheduler bash -c "cd /opt/project/dbt/nyc_taxi && dbt debug"
   ```
   It must end with `All checks passed!`.
6. **Run the pipeline:** open Airflow at http://localhost:8080 (user `airflow`, password `airflow`),
   **unpause** `nyc_taxi_pipeline`, then start the backfill of February (next section). The first run
   also loads all of January, so it takes longer (about 5–10 minutes); the other days take 2–3 minutes each.
7. **Dashboard:** open Metabase at http://localhost:3000 and log in with `METABASE_ADMIN_EMAIL` /
   `METABASE_ADMIN_PASSWORD` from `.env` (the password you chose in step 3).
   The dashboard **NYC Taxi - Snowstorms 2026 (package 2)** is in the collection *NYC Taxi pipeline*.
8. **dbt docs and the lineage graph** (optional):
   ```bash
   docker compose --profile docs up dbt-docs
   ```
   then open http://localhost:8081.

9. **Loader tests** (optional, no BigQuery needed): check that the 28 daily loads plus the rows dated
   outside February cover every row of the February file exactly once, and that the files match the
   control numbers:
   ```bash
   docker compose run --rm airflow-scheduler python -m pytest /opt/project/tests -q
   ```

**If something doesn't start**

| Symptom | Fix |
|---------|-----|
| `metabase-setup` exited with an error about the key | the key wasn't in `keys/` yet: add it, then `docker compose up -d metabase-setup` |
| `metabase-setup` exited with `METABASE_ADMIN_PASSWORD is not set` | choose a password in `.env`, then `docker compose up -d metabase-setup` |
| a task fails with `GCP_PROJECT_ID`, `BQ_DATASET` or `BQ_LOCATION is not set` | `.env` is missing, or the value is empty or still the example one; fix it, then `docker compose up -d` |
| `dbt debug` fails with `Access Denied` | the service account is missing one of the two roles |
| `Access Denied` after changing `.env` | Docker reads `.env` only when it creates the containers: `docker compose up -d --force-recreate`; also check `GCP_PROJECT_ID`, `BQ_DATASET` and `GCP_KEY_FILE` |
| `Custom quota exceeded` | a shared project's daily query limit; it resets at midnight Pacific Time (15:00 in Jakarta). Avoid `--full-refresh` and `select *` |
| `Billing has not been enabled` / DML not allowed | link billing to the project (Google Cloud Console → Billing) |
| Airflow containers keep restarting | give Docker more memory, at least 6 GB (Settings → Resources; on Windows in `.wslconfig`, see above) |
| `short read` / `unexpected EOF` during `up` | the image download was cut off: run `docker compose pull metabase`, then `docker compose up -d --build` again |

Stop everything with `docker compose down` (add `-v` to also delete Airflow's and Metabase's databases
and the downloaded files).

## 6. How to run one day again, and how to backfill

### What one Dag run does

```text
load_first_month >> [load_taxi_day, load_weather_day]
[load_taxi_zones, load_taxi_day, load_weather_day] >> dbt_seed
dbt_seed >> build_staging >> build_dimensions >> build_fact_trips >> build_marts >> report
```

One run handles one February day, taken from Airflow's `{{ ds }}`. `load_first_month` loads January only if
it is missing. Each `dbt build` step runs the models and their tests, so a failed task or test stops the run.
A task is retried once, and `max_active_runs=1` keeps two days from writing the same tables together.

### Backfill February

One run per day, one at a time:
```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id nyc_taxi_pipeline --from-date 2026-02-01 --to-date 2026-02-28 --max-active-runs 1
```
Or in the UI: **Trigger** → **Backfill**, from 2026-02-01 to 2026-02-28, max active runs 1.

### Run one day again

Open the DAG's **Runs** tab, select the backfill run (for example,
2026-02-15), choose **Clear** for the whole run, and confirm. Wait for the run to return to **success**
before comparing the counts below.

### Why running a day twice gives the same tables

| Step | How it stays idempotent |
|------|-------------------------|
| `load_first_month` | does nothing if `load_manifest` says January is complete; otherwise deletes all rows of the January file, then loads it |
| `load_taxi_day` | deletes the rows of the February file for that day (and its rows dated outside February), then loads them again |
| `load_weather_day` | deletes the weather of that day, then loads it again |
| `load_taxi_zones` | replaces the whole table (`WRITE_TRUNCATE`) |
| `stg_yellow_trips`, `agg_trips_hourly` | `insert_overwrite`: the day's partitions are replaced |
| `fact_trips` | `merge` on `unique_key='trip_key'`: an existing trip is updated, not added again |

### Check the result

After all 28 February runs have succeeded, check the control numbers:
```bash
docker compose exec airflow-scheduler bash -c "cd /opt/project/dbt/nyc_taxi && dbt show --select control_numbers --output json"
```

The `report` task prints the row counts at the end of every run. To compare a day before and after running
it again, run this, clear the run, wait for success, and run it again (it checks 15 February by default):
```bash
docker compose exec airflow-scheduler bash -c "cd /opt/project/dbt/nyc_taxi && dbt show --select rerun_check --output json"
```

**Verified rerun.** We cleared the existing 15 February Airflow run and ran the check before and after it
returned to success. All seven counts matched.

| Table or partition | Before | After |
|--------------------|-------:|------:|
| Raw taxi rows | 7,124,755 | 7,124,755 |
| Raw taxi rows on 15 February | 113,601 | 113,601 |
| Cleaned staging rows | 6,996,449 | 6,996,449 |
| Trip fact rows | 6,996,449 | 6,996,449 |
| Trip fact rows on 15 February | 112,052 | 112,052 |
| Hourly aggregate rows | 9,026 | 9,026 |
| Raw hourly weather rows | 1,416 | 1,416 |

![Row counts before running 15 February again](docs/images/rerun-before.png)

![Row counts after running 15 February again](docs/images/rerun-after.png)

### Incremental models and what a daily run reads

The trip tables are partitioned by pickup date, and each run passes `from_date` (the day before) and
`to_date` (the day) to dbt.

- `fact_trips` uses `merge` with `unique_key='trip_key'`: new trips are inserted and matching trips are
  updated. `incremental_predicates` limits the scan of the target table to the same days.
- `agg_trips_hourly` uses `insert_overwrite`: it replaces the affected day partitions.
- The marts are rebuilt from this small aggregate only.

Why the day before: the February file contains trips picked up on 31 January. They arrive with the
1 February run, so that run has to rebuild 31 January too.

**How much one daily run processed.** From the Airflow log of the 15 February rerun, with both months loaded:

| Model | Reads from | Size of that table | Processed by the run | Share |
|-------|------------|-------------------:|---------------------:|------:|
| `stg_yellow_trips` | `raw_yellow_trips` | 1,315.6 MiB | 153.8 MiB | 11.7 % |
| `fact_trips` | `stg_yellow_trips` | 2,196.3 MiB | 143.2 MiB | 6.5 % |
| `agg_trips_hourly` | `fact_trips` | 2,068.9 MiB | 21.0 MiB | 1.0 % |

The five marts together processed about 1.5 MiB. The processed amount also includes the affected days of the
target table. dbt tests and the raw loads are not counted.

A `merge` never deletes rows. If a loaded trip must be removed from the fact table, run a full refresh. It
reads much more data, so it is not part of the daily run:
```bash
docker compose exec airflow-scheduler bash -c "cd /opt/project/dbt/nyc_taxi && dbt build --full-refresh"
```

## 7. Data problems we found, what we decided, and why

All counts below are from our own raw table: `dbt show --select data_problems --limit 50`
([`analyses/data_problems.sql`](dbt/nyc_taxi/analyses/data_problems.sql)). The code is in
[`stg_yellow_trips.sql`](dbt/nyc_taxi/models/staging/stg_yellow_trips.sql); each decision is commented there.

| # | Problem | What we found (numbers from `data_problems`, our own raw table) | Decision | Why |
|---|---------|------------------------|----------|-----|
| 1 | **Wrong dates** | 10 rows picked up outside Jan–Feb 2026 (late December, early March); 12 rows of the February file picked up in January (mostly 31 January); 1 row of the January file picked up on 1 February | Raw keeps every row of both files (so it matches the control numbers). Staging keeps a trip if its pickup date is in the period, whatever file it came in, and assigns it to the day it was picked up. | A trip belongs to the day it happened, not to the file it was published in. Rows outside the period belong to another package's months. |
| 2 | **No trip ID** | 60,107 keys (vendor, pickup, drop-off, 2 zones) have more than one row; 60,070 are a pair with the same amounts, one with a minus sign, that adds up to 0; 17 keys have no negative row | `trip_key` = md5 of the five columns. Rows identical in every column are counted once. The other rows of a key are corrections of that trip: we **add their amounts up** into one trip. | The negative row is a refund/dispute of the positive one (mostly payment types 4 Dispute, 2 Cash, 3 No charge). Adding up gives what the trip really earned; picking one of the rows would count a refunded trip as revenue. |
| 3 | **Negative amounts, 0 miles, ending before starting** | 67,275 rows with a negative total, 248,988 rows with 0 miles, 3 rows that end before they start | After adding up, trips with a total ≤ 0 are removed (refunded, or a refund without its trip), and trips that end before they start are removed. 0-mile and very short trips **stay** for trips and revenue but get `is_valid_for_speed = false` (speed only counts trips of 1 min–3 h at 1–80 mph). | A 0-mile trip was still paid for, so dropping it would undercount trips and revenue; but its speed is meaningless and would distort the speed answer. |
| 4 | **passenger_count missing** | 2,111,375 rows (29.6 % of the period) — **all** of them have `payment_type = 0` (Flex Fare), and `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge` and `Airport_fee` are empty too | Keep these trips; leave `passenger_count` empty (flag `is_passenger_count_missing`); never guess a number. | They are real, paid trips (normal fares and distances): deleting them would remove 29.6 % of all trips and every Flex Fare trip. None of our questions needs the passenger count. |
| 5 | **tip_amount not recorded for every payment type** | the data dictionary: *"automatically populated for credit card tips. Cash tips are not included."* 3,896,075 card rows have a tip; only 40 cash rows do | Tips are only averaged over **credit card trips** (`is_tip_recorded`), and as a share of the fare. | Cash trips have a tip of 0 in the data even when the rider tipped: including them would make every average tip too low, and differently low in each hour depending on how many people pay cash. |

The 17 keys without a negative row are also added up into one trip each. Some may be two separate trips
or a near-duplicate record; we accept this because it affects only 17 of about 7 million trips.

Other decisions: raw timestamps have no time zone (New York wall-clock time); BigQuery stores them as
`TIMESTAMP`, so they show as UTC. Staging turns them back into `DATETIME` with the same wall-clock time, so
they line up with the weather, which we ask for in New York time.

## 8. Results

**Control numbers.** Our BigQuery counts from `dbt show --select control_numbers` match all three
assignment controls. The files contain 7,124,755 raw rows in total. Ten have pickup dates outside
January–February. Trips published in the other month’s file still count in the period when their
pickup date is in January or February.

| check | our rows | control number |
|-------|----------|----------------|
| rows in `yellow_tripdata_2026-02.parquet` | 3,399,866 | 3,399,866 |
| rows in `yellow_tripdata_2026-01.parquet` | 3,724,889 | 3,724,889 |
| rows with a pickup date in Jan–Feb 2026 | 7,124,745 | 7,124,745 |

After cleaning, `fact_trips` holds 6,996,449 trips (from 7,124,745 raw rows in the period).

**Airflow grid: all 28 February runs succeeded.** Run from a fresh clone on a second laptop
into an empty dataset on 28 December 2026, 15:25–16:21 (Jakarta time).

![Airflow grid with 28 successful backfill runs](docs/images/airflow-grid.png)

**dbt tests: 60 of 60 passed.**

![dbt test output](docs/images/dbt-test.png)

**dbt docs lineage graph.**

![dbt docs lineage graph](docs/images/dbt-lineage.png)

**Dashboard.**

![Metabase storm dashboard](docs/images/dashboard.png)

**Control numbers from BigQuery.**

![Control numbers output](docs/images/control-numbers.png)

## 9. Answers to our questions

All numbers below come from `dbt show --select answers --limit 100 --output json` ([`analyses/answers.sql`](dbt/nyc_taxi/analyses/answers.sql))
and the dashboard, i.e. from our own tables.

**Main question.**

| Storm | Snow (cm) | Trips vs normal | Speed vs normal | Revenue vs normal | Days to normal: trips / speed / revenue | Days until all three are normal |
|-------|-----------|-----------------|-----------------|-------------------|------------------------------------------|---------------------------------|
| 25 January | 19.7 | −60.7 % | −13.1 % | −60.7 % | 2 / 6 / 6 | 6 (first normal day 31 January) |
| 22–23 February | 22.0 | −49.7 % | +9.2 % | −51.6 % | 2 / 1 / 2 | 2 (first normal day 25 February) |

Both storms cut taxi trips sharply, and the January storm took longer to recover. On 25 January the storm
day lost 60.7 % of trips, revenue fell by the same amount, and taxis were 13.1 % slower than on a normal
Sunday. Snowfall was heaviest from 11:00 to 14:00 (up to 2.5 cm per hour). The worst hours for trips were
13:00 (−77.4 %), 17:00 (−79.3 %) and 18:00 (−77.9 %): trips stayed low after the peak, while about 1 cm per
hour was still falling and 30 cm of snow lay on the ground.

The number of trips was back within 10 % of normal after two days (27 January). Speed took six days: it stayed
14 to 18 % below normal from 27 to 30 January. Revenue also took six days, but because it was *higher* than
normal on those days (+20 to +30 %), not lower. All three were normal together for the first time on
31 January. That recovery was not stable yet: speed was more than 10 % below normal again on 2–5 February.

The February storm spread its damage over two days: 22 February bottomed out at
−80.2 % (23:00) and −77.7 % (21:00), and the morning of 23 February was even emptier at −93.9 % (07:00) and
−93.8 % (08:00), the worst single hours of the whole period. It was still snowing heavily then (1.6 to
1.9 cm per hour), with about 35 cm of snow on the ground; the depth reached 48 cm that evening. Yet traffic
was back to normal just two days later (25 February), and average speed during the storm was actually 9.2 %
*higher* than normal among trips that qualified for the speed metric.

**Question 2 (boroughs).** In heavy snow (the 9 heaviest snowing hours), Manhattan loses the most taxi trips
of the five boroughs, both in absolute numbers and relative to the same weekday and hour: −81.4 %, ahead of
Brooklyn (−75.8 %), Queens (−75.5 %), the Bronx (−72.3 %) and Staten Island (−68.0 %). The only complete
shutdown is the Newark airport zone (EWR): −100.0 % in heavy snow — no yellow taxi picks up there at all while
it snows hard. In light snow the picture is milder and even positive in Staten Island (+22.0 %, whose very
small baseline makes it jump around), while airport-adjacent Queens is already at −23.8 %.

**Question 3 (tips).** Riders who pay by card tip a slightly bigger share of the fare while it snows: 21.50 %
of the fare over 191,080 snowing-hour card trips, vs 21.13 % over 4,109,415 dry-hour card trips.
These pooled ratios mix different hours of the day. Comparing the same hours (both sides weighted by the
snowing-hour card trips), the share is 21.57 % while snowing vs 20.90 % when dry, a difference of +0.67 points. The results describe the observed trips and may reflect differences in where
people travelled, which trips they took, or how much they paid.

## 10. Known limitations

- **Storm 2 is near the end of our data.** Our data stops on 28 February, five days after the storm, with
  snow still on the ground. The first normal day was 25 February, but on 27 February revenue was outside the
  10 % range again (+10.4 %), so we can't tell how stable that recovery was.
- **One weather point for the whole city.** Central Park's weather is used for all five boroughs and
  Newark; snowfall in Staten Island or at JFK can differ.
- **The baseline is small.** Monday has only 4 normal days and Sunday only 5, and those are the weekdays the
  storms hit; the other weekdays have 6 or 7. Early January is still a holiday period, and 17–18 January
  (10.1 cm of snow) count as normal days because they are not one of the two storms. One unusual normal day
  moves the baseline.
- **"Normal" is a choice.** The 10 % threshold and the 7-day storm window are our decisions (dbt vars).
  Another threshold gives another number of recovery days. A day more than 10 % *above* normal also
  counts as not normal.
- **Corrections that arrive later.** A refund row has the same pickup time as its trip, so it always lands
  on the same day and is added up in the same run. If a provider ever sent a refund for an old trip after
  that day had run, the trip would drop out of staging but stay in `fact_trips` with its old amount, because a merge
  updates and inserts but never deletes. `dbt build --full-refresh` rebuilds everything from raw and fixes it.
- **Speed is the speed of the taxis that drove.** Fewer trips in a storm can mean emptier roads, so a
  higher speed does not mean that driving was easier.

## 11. Sources, including code from the internet and AI tools

- NYC Taxi & Limousine Commission, trip record data and the yellow taxi data dictionary (5 November 2026).
- Open-Meteo Historical Weather API, https://open-meteo.com/en/docs/historical-weather-api.
- Course material, https://github.com/oktavianidewi/uc-de-material: the Airflow Docker Compose file
  (week-9), the Airflow + dbt Dockerfile and the BashOperator dbt pattern (week-11), the Metabase
  service (week-14). Our versions are adapted from them.
- Apache Airflow, dbt (dbt-bigquery) and Metabase documentation (incremental models, `incremental_predicates`,
  Metabase REST API).
- **AI tools:** Claude (Anthropic) via Claude Code was used to scaffold the repository structure, Docker
  setup, ingestion loaders, dbt models, Metabase setup script and README; the group reviewed, ran and
  changed the code, and every number in this README comes from our own tables (the control numbers in
  section 8 are checked against the assignment's published control counts). OpenAI Codex resumed
  the work, verified the backfill and dbt results, and updated the documentation and screenshot script.
  Claude (chat) was later used to review the project and suggest fixes. Claude Code also guided the fresh-clone test on a second laptop and suggested the `.env` configuration change and the Windows notes; Ethan ran the test and applied the changes. Claude (chat) also helped reorganize this README and explain the marts and the Dag.