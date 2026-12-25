# Medallion Airlines — Databricks Lakehouse Projects

Medallion architecture (bronze -> silver -> gold) builds over the Databricks sample
ASA airlines on-time performance dataset, implemented as Lakeflow Spark Declarative
Pipelines (SDP, serverless) with AI/BI gold dashboards.

## Projects

| Folder | Scope | Pipeline (workspace) | Tables |
| --- | --- | --- | --- |
| `medallion_airlines_2008_pipeline/` | Year 2008 only | `medallion_airlines_2008_pipeline` | `workspace.bronze.flights_2008_raw`, `workspace.silver.flights_2008_cleaned`, `workspace.gold.flights_2008_by_*` |
| `medallion_airlines_pipeline/` | Full history 1987-2008 (22 years) | `medallion_airlines_pipeline` | `workspace.bronze.flights_raw`, `workspace.silver.flights_cleaned`, `workspace.gold.flights_by_*` |

## Medallion layers (both projects)

* **Bronze** — Streaming Table via Auto Loader on `dbfs:/databricks-datasets/asa/airlines/`
  (scoped by `pathGlobFilter`; per-year append flows for the multi-year backfills).
  Raw strings as delivered, plus `_ingest_ts` / `_source_file` lineage columns.
* **Silver** — Materialized view: snake_case rename, `NA` -> NULL, typed numerics,
  derived `flight_date` / `route` / `is_delayed` / `delay_category`, exact-duplicate
  removal, 3 warn-level expectations, liquid clustering on `flight_date`.
* **Gold** — Materialized views over completed (non-cancelled, non-diverted) flights:
  carrier-month KPIs, route KPIs, and delay minutes by cause
  (carrier / weather / NAS / security / late aircraft).

Metric definitions: a flight is **delayed** when it arrives more than 0 minutes late;
`on_time_pct` = non-delayed / total completed flights. Delay-cause minutes exist only
for 2003+ (raw cause fields start in 2003).

## Verified metrics

### 2008 pipeline (`medallion_airlines_2008_pipeline/`)

| Metric | Value |
| --- | --- |
| Bronze rows | 7,009,728 |
| Silver rows | 7,009,724 (4 duplicates dropped) |
| Completed flights | 6,855,025 |
| On-time % / Delayed % | 56.54 / 43.46 |
| Avg arrival delay | 8.17 min |

### Full-history pipeline (`medallion_airlines_pipeline/`)

| Metric | Value |
| --- | --- |
| Bronze rows (all 22 years) | 123,534,969 |
| Silver rows (167 duplicates dropped) | 123,534,802 |
| Completed flights | 120,947,293 |
| On-time % | 52.18 |
| Avg arrival delay | 7.05 min |

## Dashboards

* `medallion_airlines_2008_pipeline/Gold Airlines 2008 Business Overview.lvdash.json`
  — KPI counters, monthly on-time trend (top 6 carriers), outcome mix, carrier
  volume/punctuality bars, top-15 route sankey, worst routes, carrier scorecard,
  delay-cause breakdown. Filters: Carrier, Month, Origin, Destination, Outcome.
* `medallion_airlines_pipeline/Gold Airlines Business Overview.lvdash.json`
  — same layout over the full 1987-2008 history with an additional Year filter.
* `medallion_airlines_pipeline/explorations/gold_business_insights.ipynb`
  — exploration notebook with gold-layer visuals.

## Repo layout

```
medallion_airlines_2008_pipeline/
  transformations/bronze/flights_2008_raw.py
  transformations/silver/flights_2008_cleaned.py
  transformations/gold/flights_2008_by_carrier_month.py
  transformations/gold/flights_2008_by_route.py
  transformations/gold/flights_2008_by_delay_cause.py
  Gold Airlines 2008 Business Overview.lvdash.json
medallion_airlines_pipeline/
  transformations/bronze/flights_raw.py
  transformations/silver/flights_cleaned.py
  transformations/gold/flights_by_carrier_month.py
  transformations/gold/flights_by_route.py
  transformations/gold/flights_by_delay_cause.py
  explorations/gold_business_insights.ipynb
  Gold Airlines Business Overview.lvdash.json
```

Each project folder mirrors its SDP pipeline root, which includes every file under
`transformations/**`.
