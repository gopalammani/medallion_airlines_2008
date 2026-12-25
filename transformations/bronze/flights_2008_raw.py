# BRONZE LAYER — raw ingestion of the 2008 ASA airlines on-time performance CSV.
# Every column lands exactly as delivered (untouched STRING text); bronze only appends
# lineage metadata (_ingest_ts, _source_file) so each row can be audited. The glob is
# scoped to 2008.csv from the very first listing, so no backfill append flows are needed.

from pyspark import pipelines as dp  # Spark Declarative Pipelines dataset decorators
from pyspark.sql import functions as F  # column expressions for the lineage metadata

# Source directory of the Databricks sample ASA airlines dataset (one CSV per year,
# 1987-2008+; each file has 29 columns and "NA" null markers).
SOURCE_DIR = "dbfs:/databricks-datasets/asa/airlines/"

# Only the 2008 file belongs to this pipeline. NOTE Auto Loader behavior: the checkpoint
# records every file present in the directory at first listing — even glob-excluded ones —
# so a glob must never be widened later; onboard additional years with a dedicated
# append_flow with its own fresh checkpoint instead.
YEAR_GLOB = "{2008}.csv"


@dp.table(  # streaming table: Auto Loader ingests the file incrementally and exactly once
    name="workspace.bronze.flights_2008_raw",  # publish as a pipeline-owned table in the bronze schema
    comment=(
        "Raw ASA 2008 flight data ingested as-is (all columns STRING) with lineage "
        "columns _ingest_ts and _source_file."
    ),
)
def flights_2008_raw():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", YEAR_GLOB)  # only ingest the 2008 file from the dataset directory
        .load(SOURCE_DIR)  # point Auto Loader at the ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )
