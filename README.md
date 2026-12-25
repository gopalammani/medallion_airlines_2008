# Medallion Airlines 2008 — Databricks Lakeflow SDP Pipeline

End-to-end medallion architecture (bronze -> silver -> gold) for the ASA airlines
2008 on-time performance dataset, built as a Lakeflow Spark Declarative Pipeline
(serverless) with an AI/BI gold dashboard.

## Source

`/databricks-datasets/asa/airlines/2008.csv` — 7,009,728 rows, 29 columns, "NA" null markers.

## Pipeline

Pipeline name: `medallion_airlines_2008_pipeline` (Unity Catalog `workspace`, serverless).
The pipeline includes every file under `transformations/**` — the repo layout mirrors the
pipeline root exactly.

| Layer | Dataset | Type | Notes |
| --- | --- | --- | --- |
| Bronze | `workspace.bronze.flights_2008_raw` | Streaming table | Auto Loader (`pathGlobFilter` 2008.csv), raw strings + `_ingest_ts` / `_source_file` lineage |
| Silver | `workspace.silver.flights_2008_cleaned` | Materialized view | snake_case, NA->NULL, typed numerics, 3 warn expectations, dedup, liquid clustering on `flight_date` |
| Gold | `workspace.gold.flights_2008_by_carrier_month` | Materialized view | Carrier-month KPIs over completed flights |
| Gold | `workspace.gold.flights_2008_by_route` | Materialized view | Route KPIs over completed flights |
| Gold | `workspace.gold.flights_2008_by_delay_cause` | Materialized view | Delay minutes by cause |

## Verified metrics (2008)

| Metric | Value |
| --- | --- |
| Bronze rows | 7,009,728 |
| Silver rows | 7,009,724 (4 duplicates dropped) |
| Completed flights | 6,855,025 |
| On-time % / Delayed % | 56.54 / 43.46 |
| Avg arrival delay | 8.17 min |
| Delay minutes by cause | late aircraft 31.7M, NAS 26.2M, carrier 24.0M, weather 4.6M, security 0.1M |

Metric definitions: metrics count completed (non-cancelled, non-diverted) flights only;
a flight is delayed when it arrives more than 0 minutes late.

## Dashboard

`Gold Airlines 2008 Business Overview.lvdash.json` — AI/BI dashboard with KPI counters,
monthly on-time trend (top 6 carriers), outcome mix, carrier volume/punctuality bars,
top-15 route sankey, worst-routes bar, carrier scorecard, and delay-cause breakdown.
Filters: Carrier, Month, Origin, Destination, Outcome.

## Repo layout

```
transformations/bronze/flights_2008_raw.py
transformations/silver/flights_2008_cleaned.py
transformations/gold/flights_2008_by_carrier_month.py
transformations/gold/flights_2008_by_route.py
transformations/gold/flights_2008_by_delay_cause.py
Gold Airlines 2008 Business Overview.lvdash.json
```
