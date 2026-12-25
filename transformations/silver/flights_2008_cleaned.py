# SILVER LAYER — cleansing of the raw 2008 bronze flights into a typed, trustworthy table.
# Renames columns to snake_case, converts "NA" markers to real NULLs, casts numerics
# to INT, derives flight_date / route / is_delayed / delay_category, and removes exact
# duplicates. Quality expectations monitor month/day ranges and delay completeness.

from pyspark import pipelines as dp  # Spark Declarative Pipelines dataset decorators
from pyspark.sql import functions as F  # col(), expr(), when(), make_date(), concat_ws()

# Explicit mapping: raw CSV header name -> snake_case silver column name (29 business columns)
RENAME_MAP = {
    "Year": "year",                              # flight calendar year
    "Month": "month",                            # flight month (1-12)
    "DayofMonth": "day_of_month",                # day within the month
    "DayOfWeek": "day_of_week",                  # 1=Monday ... 7=Sunday
    "DepTime": "dep_time",                       # actual departure time (HHMM)
    "CRSDepTime": "crs_dep_time",                # scheduled departure time (HHMM)
    "ArrTime": "arr_time",                       # actual arrival time (HHMM)
    "CRSArrTime": "crs_arr_time",                # scheduled arrival time (HHMM)
    "UniqueCarrier": "unique_carrier",           # airline carrier code
    "FlightNum": "flight_num",                   # flight number
    "TailNum": "tail_num",                        # aircraft tail number
    "ActualElapsedTime": "actual_elapsed_time",  # gate-to-gate minutes
    "CRSElapsedTime": "crs_elapsed_time",        # scheduled elapsed minutes
    "AirTime": "air_time",                       # wheels-up to wheels-down minutes
    "ArrDelay": "arr_delay",                     # arrival delay in minutes
    "DepDelay": "dep_delay",                     # departure delay in minutes
    "Origin": "origin",                          # origin airport code
    "Dest": "dest",                               # destination airport code
    "Distance": "distance",                       # route distance in miles
    "TaxiIn": "taxi_in",                          # taxi-in minutes at arrival
    "TaxiOut": "taxi_out",                        # taxi-out minutes at departure
    "Cancelled": "cancelled",                     # 1 = flight was cancelled
    "CancellationCode": "cancellation_code",      # reason code when cancelled
    "Diverted": "diverted",                       # 1 = flight was diverted
    "CarrierDelay": "carrier_delay",              # delay minutes caused by the carrier
    "WeatherDelay": "weather_delay",              # delay minutes caused by weather
    "NASDelay": "nas_delay",                      # delay minutes caused by the national air system
    "SecurityDelay": "security_delay",            # delay minutes caused by security
    "LateAircraftDelay": "late_aircraft_delay",    # delay minutes inherited from a late aircraft
}

# Columns that must become integer (raw text may contain the "NA" null marker)
INTEGER_COLS = [
    "year", "month", "day_of_month", "day_of_week",               # date components
    "dep_time", "crs_dep_time", "arr_time", "crs_arr_time",       # time fields
    "flight_num",                                                   # flight identifier
    "actual_elapsed_time", "crs_elapsed_time", "air_time",       # duration fields
    "arr_delay", "dep_delay",                                     # delay measures
    "distance", "taxi_in", "taxi_out",                            # distance / taxi measures
    "cancelled", "diverted",                                      # status flags
    "carrier_delay", "weather_delay", "nas_delay",               # delay causes (part 1)
    "security_delay", "late_aircraft_delay",                       # delay causes (part 2)
]

# Columns that stay descriptive strings
STRING_COLS = ["unique_carrier", "tail_num", "origin", "dest", "cancellation_code"]


@dp.materialized_view(  # materialized view: batch cleansed copy of bronze, auto-refreshed on changes
    name="workspace.silver.flights_2008_cleaned",  # publish as a pipeline-owned table in the silver schema
    comment=(
        "Cleansed ASA 2008 flights: snake_case columns, NA->NULL, typed numerics, "
        "derived flight_date/route/is_delayed/delay_category, exact duplicates removed."
    ),
    cluster_by=["flight_date"],  # liquid clustering on the main analytical filter column
)
@dp.expect("valid_month", "month BETWEEN 1 AND 12")  # warn-level: month must be a real calendar month
@dp.expect("valid_day_of_month", "day_of_month BETWEEN 1 AND 31")  # warn-level: day must be 1-31
@dp.expect(  # warn-level: completed flights must record an arrival delay
    "completed_flight_has_arr_delay",
    "cancelled = 1 OR diverted = 1 OR arr_delay IS NOT NULL",
)
def flights_2008_cleaned():
    bronze_df = spark.read.table("workspace.bronze.flights_2008_raw")  # batch-read the bronze dataset

    # Rename every raw column to its snake_case name in one projection (keep lineage columns)
    renamed_df = bronze_df.select(
        [F.col(raw_name).alias(clean_name) for raw_name, clean_name in RENAME_MAP.items()]
        + ["_ingest_ts", "_source_file"]  # carry the bronze lineage columns through the rename
    )

    # Type the columns: trim whitespace, convert the "NA" marker to NULL, then cast
    typed_df = renamed_df.select(
        *[F.expr(f"nullif(trim(`{c}`), 'NA')").cast("int").alias(c) for c in INTEGER_COLS],
        *[F.expr(f"nullif(trim(`{c}`), 'NA')").alias(c) for c in STRING_COLS],
        "_ingest_ts",  # keep the bronze lineage columns for auditability
        "_source_file",
    )

    # Add analyst-friendly derived columns used across silver and gold
    enriched_df = (
        typed_df
        .withColumn("flight_date", F.make_date("year", "month", "day_of_month"))  # real DATE from the date parts
        .withColumn("route", F.concat_ws("-", F.col("origin"), F.col("dest")))      # route key like 'JFK-LAX'
        .withColumn(  # delay flag: arrived more than 0 minutes late on a completed flight
            "is_delayed",
            (F.col("arr_delay") > 0) & (F.col("cancelled") == 0) & (F.col("diverted") == 0),
        )
        .withColumn(  # human-readable bucket for reporting and dashboards
            "delay_category",
            F.when(F.col("cancelled") == 1, "cancelled")      # flight never took off
            .when(F.col("diverted") == 1, "diverted")         # flight landed somewhere else
            .when(F.col("arr_delay").isNull(), "unknown")      # no arrival delay recorded
            .when(F.col("arr_delay") <= 0, "on_time")          # on or ahead of schedule
            .when(F.col("arr_delay") <= 60, "slight_delay")    # 1-60 minutes late
            .otherwise("major_delay"),                          # more than 60 minutes late
        )
    )

    # Remove exact duplicate flights: rows identical on all 29 business columns
    return enriched_df.dropDuplicates(list(RENAME_MAP.values()))
