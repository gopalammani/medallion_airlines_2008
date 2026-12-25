# GOLD LAYER — business aggregate 1: monthly operating performance per carrier for 2008.
# One row per carrier per month with flight counts, delay counts, average delays
# and the on-time percentage. Metrics count completed (non-cancelled, non-diverted)
# flights only; a flight is "delayed" when it arrives more than 0 minutes late.

from pyspark import pipelines as dp  # Spark Declarative Pipelines dataset decorators
from pyspark.sql import functions as F  # count(), avg(), sum(), when(), round()


@dp.materialized_view(  # materialized view: rebuilt/incrementally refreshed from silver
    name="workspace.gold.flights_2008_by_carrier_month",  # publish into the gold schema
    comment=(
        "Carrier-month KPIs over completed 2008 flights: totals, delayed flights, "
        "average arrival/departure delay and on-time percentage."
    ),
    cluster_by=["unique_carrier"],  # liquid clustering on the carrier filter column
)
def flights_2008_by_carrier_month():
    completed_df = (  # keep only completed flights: metrics exclude cancelled and diverted ones
        spark.read.table("workspace.silver.flights_2008_cleaned")
        .filter((F.col("cancelled") == 0) & (F.col("diverted") == 0))
    )
    return (
        completed_df
        .groupBy("unique_carrier", "year", "month")  # one row per carrier per month
        .agg(
            F.count("*").alias("total_flights"),  # number of completed flights
            F.sum(F.when(F.col("is_delayed"), 1).otherwise(0)).alias("delayed_flights"),  # arrivals > 0 min late
            F.round(F.avg("arr_delay"), 2).alias("avg_arr_delay_min"),   # average arrival delay in minutes
            F.round(F.avg("dep_delay"), 2).alias("avg_dep_delay_min"),   # average departure delay in minutes
        )
        .withColumn(  # on-time share = non-delayed flights / total flights, in percent
            "on_time_pct",
            F.round(100 * (F.col("total_flights") - F.col("delayed_flights")) / F.col("total_flights"), 2),
        )
    )
