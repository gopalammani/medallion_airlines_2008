# GOLD LAYER — business aggregate 3: total delay minutes attributed to each cause.
# One row per delay cause per year (carrier, weather, national air system, security,
# late aircraft) with the total minutes recorded across that year's completed flights.

from pyspark import pipelines as dp  # Spark Declarative Pipelines dataset decorators
from pyspark.sql import functions as F  # sum(), coalesce(), lit()


@dp.materialized_view(  # materialized view: rebuilt/incrementally refreshed from silver
    name="workspace.gold.flights_by_delay_cause",  # publish into the gold schema
    comment="Total delay minutes by cause (carrier, weather, NAS, security, late aircraft) over completed flights.",
)
def flights_by_delay_cause():
    completed_df = (  # keep only completed flights: metrics exclude cancelled and diverted ones
        spark.read.table("workspace.silver.flights_cleaned")
        .filter((F.col("cancelled") == 0) & (F.col("diverted") == 0))
    )
    # One wide row of per-cause totals per year (coalesce to 0 when a cause has no minutes)
    cause_totals_df = (
        completed_df
        .groupBy("year")  # one wide totals row per flight year
        .agg(
            F.coalesce(F.sum("carrier_delay"), F.lit(0)).alias("carrier"),          # carrier-caused minutes
            F.coalesce(F.sum("weather_delay"), F.lit(0)).alias("weather"),          # weather-caused minutes
            F.coalesce(F.sum("nas_delay"), F.lit(0)).alias("nas"),                  # national air system minutes
            F.coalesce(F.sum("security_delay"), F.lit(0)).alias("security"),        # security-caused minutes
            F.coalesce(F.sum("late_aircraft_delay"), F.lit(0)).alias("late_aircraft"),  # inherited late-aircraft minutes
        )
    )
    # Reshape each year's wide totals row into one tidy row per delay cause using stack
    return cause_totals_df.selectExpr(
        "year",  # keep the flight year next to each cause row
        "stack(5, "
        "'carrier_delay', carrier, "
        "'weather_delay', weather, "
        "'nas_delay', nas, "
        "'security_delay', security, "
        "'late_aircraft_delay', late_aircraft"
        ") AS (delay_cause, total_delay_min)"
    )
