"""The dashboard's questions: plain SQL on the marts. {marts} becomes the dataset from BQ_DATASET.

position = (row, col, width, height) on Metabase's 24-column dashboard grid.
"""

DASHBOARD_NAME = "NYC Taxi - Snowstorms 2026 (package 2)"

QUESTIONS = [
    {
        "name": "1. Storm summary: trips, speed, revenue and recovery",
        "description": "One row per storm, compared with the same weekday on normal days.",
        "display": "table",
        "position": (0, 0, 24, 6),
        "sql": """
select
  storm_name                       as storm,
  snowfall_cm                      as snow_cm,
  trips_on_storm_days              as trips,
  trips_vs_baseline_pct            as trips_pct,
  speed_vs_baseline_pct            as speed_pct,
  revenue_vs_baseline_pct          as revenue_pct,
  days_to_recover_trips            as days_trips,
  days_to_recover_speed            as days_speed,
  days_to_recover_revenue          as days_revenue,
  days_to_recover                  as days_all_three
from `{marts}.mart_storm_summary`
order by storm_id
""",
    },
    {
        "name": "2. Trips per day vs the same weekday on normal days",
        "display": "line",
        "position": (6, 0, 12, 7),
        "visualization_settings": {
            "graph.dimensions": ["date_key"],
            "graph.metrics": ["trips", "baseline_trips"],
        },
        "sql": """
select date_key, trips, baseline_trips
from `{marts}.mart_storm_daily`
order by date_key
""",
    },
    {
        "name": "3. Snowfall per day (cm)",
        "display": "bar",
        "position": (6, 12, 12, 7),
        "visualization_settings": {
            "graph.dimensions": ["date_key"],
            "graph.metrics": ["snowfall_cm"],
        },
        "sql": """
select date_key, snowfall_cm
from `{marts}.mart_storm_daily`
order by date_key
""",
    },
    {
        "name": "4. Trips, speed and revenue vs normal (%)",
        "description": "0 = the same as the average of the same weekday on normal days.",
        "display": "line",
        "position": (13, 0, 24, 7),
        "visualization_settings": {
            "graph.dimensions": ["date_key"],
            "graph.metrics": ["trips_pct", "speed_pct", "revenue_pct"],
            "series_settings": {
                "trips_pct": {"color": "#0072B2"},
                "speed_pct": {"color": "#E69F00"},
                "revenue_pct": {"color": "#009E73"},
            },
        },
        "sql": """
select
  date_key,
  trips_vs_baseline_pct   as trips_pct,
  speed_vs_baseline_pct   as speed_pct,
  revenue_vs_baseline_pct as revenue_pct
from `{marts}.mart_storm_daily`
order by date_key
""",
    },
    {
        "name": "5a. Storm 1 window, hour by hour: trips vs the same weekday and hour (%)",
        "display": "line",
        "position": (20, 0, 24, 7),
        "visualization_settings": {
            "graph.dimensions": ["pickup_hour"],
            "graph.metrics": ["trips_pct", "snowfall_cm"],
        },
        "sql": """
select pickup_hour, trips_vs_baseline_pct as trips_pct, snowfall_cm
from `{marts}.mart_storm_hourly`
where storm_window_id = 1
order by pickup_hour
""",
    },
    {
        "name": "5b. Storm 2 window, hour by hour: trips vs the same weekday and hour (%)",
        "display": "line",
        "position": (27, 0, 24, 7),
        "visualization_settings": {
            "graph.dimensions": ["pickup_hour"],
            "graph.metrics": ["trips_pct", "snowfall_cm"],
        },
        "sql": """
select pickup_hour, trips_vs_baseline_pct as trips_pct, snowfall_cm
from `{marts}.mart_storm_hourly`
where storm_window_id = 2
order by pickup_hour
""",
    },
    {
        "name": "6. Q2: trips lost per borough while it snows (%)",
        "description": "Snowing hours vs the same weekday and hour on normal, dry days.",
        "display": "bar",
        "position": (34, 0, 12, 7),
        "visualization_settings": {
            "graph.dimensions": ["pickup_borough", "snow_intensity"],
            "graph.metrics": ["trips_pct"],
        },
        "sql": """
select pickup_borough, snow_intensity, trips_vs_baseline_pct as trips_pct
from `{marts}.mart_borough_snow`
where pickup_borough != 'EWR'
order by pickup_borough, snow_intensity
""",
    },
    {
        "name": "7. Q3: card tip as % of the fare, by hour, snowing vs not",
        "description": "Credit card trips only: tips are not recorded for cash.",
        "display": "line",
        "position": (34, 12, 12, 7),
        "visualization_settings": {
            "graph.dimensions": ["hour_of_day", "weather"],
            "graph.metrics": ["tip_pct_of_fare"],
        },
        "sql": """
select
  hour_of_day,
  if(is_snowing, 'snowing', 'not snowing') as weather,
  tip_pct_of_fare
from `{marts}.mart_tips_by_snow`
order by hour_of_day, weather
""",
    },
]