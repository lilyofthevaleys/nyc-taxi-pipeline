# Group 2 presentation notes

**15 January 2027 · 15 minutes · NYC Taxi Data Pipeline, Package 2**

## Five-minute dashboard walkthrough

| Time | Show | Say |
|---|---|---|
| 0:00–0:40 | Storm summary and snowfall | We combined January–February 2026 NYC yellow taxi trips with hourly Central Park weather. We compared storm days with the same weekday on non-holiday days outside the storm windows. |
| 0:40–2:00 | Storm summary and daily comparisons | On 25 January, trips and revenue fell 60.7% and speed fell 13.1%. Trips were back within 10% of normal after two days. Speed stayed low and revenue stayed above normal for longer, so all three were normal together on 31 January, six days later. Across 22–23 February, trips fell 49.7% and revenue fell 51.6%, while recorded speed rose 9.2%. The first day back within 10% was 25 February, two days after the storm ended. |
| 2:00–3:00 | Hourly trip chart | On 23 February at 07:00, trips fell 93.9% versus a normal Monday at that hour. The speed metric covers only trips that happened and met the speed-quality rules. |
| 3:00–4:00 | Borough chart and tips chart | Manhattan had the largest relative decline among the five boroughs during heavy snow, at 81.4%. Comparing the same hours, the credit-card tip share was 21.57% while snowing vs 20.90% when dry. Use the tips chart to compare the two conditions within the same pickup hour. |
| 4:00–5:00 | Architecture and evidence in the README | Airflow loads January once and February one day at a time. BigQuery keeps the raw rows. dbt cleans the trips, joins hourly weather through the star schema, and builds the marts behind the dashboard. All three raw controls matched, 28 backfill runs succeeded, and 60 dbt tests passed. |

## Ten-minute Q&A preparation

- **How do you join trips to weather?** Keep taxi pickup time as New York wall-clock time, truncate it to the hour, and join to the Open-Meteo hour in the same time zone.
- **How do you identify a trip?** Hash the vendor, pickup time, drop-off time, and both taxi zones. Deduplicate identical rows, then net positive charges and negative adjustments for each key before keeping positive totals.
- **Why are raw and fact counts different?** Raw retains source rows and matches the file controls. Staging filters out-of-period and invalid trips and consolidates rows that belong to one trip. The fact is one row per cleaned trip.
- **Why does February 1 also rebuild January 31?** The February file carries late January rows. The pipeline rebuilds the previous pickup-date partition so those trips reach the fact and dashboard.
- **How is a rerun safe?** Loaders replace records for the relevant source and date. dbt overwrites the affected staging and aggregate partitions and merges the fact on trip key. The README documents the limitation for a correction that removes an existing fact row after its date has run.
- **How did you define recovery?** Find the first day after the storm when trip count, speed and revenue are all within 10% of their same-weekday baselines. Count days from the last storm day. The summary mart also counts the days for each measure alone.
- **What can bias the results?** Weather comes from one location, there are few comparable weekdays, and storm travel and card payment patterns can change who enters the sample.

Keep the [README evidence](../README.md#8-results) handy for the Airflow grid, dbt tests, lineage, dashboard and control counts.