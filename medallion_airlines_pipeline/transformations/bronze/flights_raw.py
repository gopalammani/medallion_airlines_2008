# BRONZE LAYER — raw ingestion of the ASA airlines on-time performance CSVs
# (the full 1987-2008 set, onboarded incrementally). Every column lands exactly as delivered
# (untouched STRING text); bronze only appends lineage metadata (_ingest_ts,
# _source_file) so each row can be audited.

from pyspark import pipelines as dp  # Spark Declarative Pipelines dataset decorators
from pyspark.sql import functions as F  # column expressions for the lineage metadata

# Source directory of the Databricks sample ASA airlines dataset (one CSV per year,
# 1987-2008+; each file has 29 columns and "NA" null markers).
SOURCE_DIR = "dbfs:/databricks-datasets/asa/airlines/"

# Years the MAIN flow below is responsible for. IMPORTANT Auto Loader behavior
# (verified by a controlled reproduction): at its very first listing a checkpoint
# records EVERY file already present in the directory as seen — even files the
# glob then excludes — so widening this glob later NEVER ingests the pre-existing
# file, whatever the listing mode or backfill settings. Keep this list aligned
# with what the main flow has already ingested, and onboard later years with a
# dedicated append_flow (see the flights_raw_backfill_* flows at the bottom):
# each starts from its OWN fresh checkpoint, so its year's file is seen as new
# and is appended exactly once. Re-running any flow never duplicates rows.
INGEST_YEARS = ["2001"]  # the main flow has fully ingested the 2001 file
YEAR_GLOB = "{" + ",".join(INGEST_YEARS) + "}.csv"  # -> '{2001}.csv'


@dp.table(  # streaming table: Auto Loader ingests new files incrementally and exactly once
    name="workspace.bronze.flights_raw",  # publish as a pipeline-owned table in the bronze schema
    comment=(
        "Raw ASA flight data ingested as-is (all columns STRING) for the years "
        "1987-2008 (main flow plus one per-year backfill flow) "
        "with lineage columns _ingest_ts and _source_file."
    ),
)
def flights_raw():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", YEAR_GLOB)  # only ingest the INGEST_YEARS files from the dataset directory
        .load(SOURCE_DIR)  # point Auto Loader at the ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


# ---- Per-year backfill flows -------------------------------------------------
# Every year other than 2001 (the main flow's year) is onboarded through its
# OWN dedicated append_flow below: each reads ONLY its own year with a glob no
# other flow touches, and runs on its OWN fresh checkpoint — so its file is
# discovered as new and appended exactly once, whatever order the flows run in.
# 2002 and 2003 were onboarded first; 1987-2000 and 2004-2008 followed in one
# batch the same day. To onboard a future year (2009+), copy one block and
# change the year (glob, flow name, comment) — nothing else needs to change.

@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2002.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2002",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2002 ASA file (5,271,359 rows) into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2002():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2002}.csv")  # ONLY the 2002 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2003.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2003",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2003 ASA file (6,488,540 rows) into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2003():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2003}.csv")  # ONLY the 2003 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1987.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1987",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1987 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1987():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1987}.csv")  # ONLY the 1987 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1988.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1988",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1988 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1988():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1988}.csv")  # ONLY the 1988 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1989.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1989",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1989 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1989():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1989}.csv")  # ONLY the 1989 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1990.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1990",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1990 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1990():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1990}.csv")  # ONLY the 1990 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1991.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1991",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1991 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1991():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1991}.csv")  # ONLY the 1991 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1992.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1992",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1992 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1992():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1992}.csv")  # ONLY the 1992 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1993.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1993",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1993 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1993():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1993}.csv")  # ONLY the 1993 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1994.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1994",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1994 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1994():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1994}.csv")  # ONLY the 1994 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1995.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1995",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1995 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1995():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1995}.csv")  # ONLY the 1995 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1996.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1996",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1996 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1996():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1996}.csv")  # ONLY the 1996 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1997.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1997",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1997 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1997():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1997}.csv")  # ONLY the 1997 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1998.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1998",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1998 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1998():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1998}.csv")  # ONLY the 1998 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 1999.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_1999",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 1999 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_1999():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{1999}.csv")  # ONLY the 1999 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2000.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2000",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2000 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2000():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2000}.csv")  # ONLY the 2000 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2004.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2004",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2004 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2004():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2004}.csv")  # ONLY the 2004 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2005.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2005",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2005 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2005():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2005}.csv")  # ONLY the 2005 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2006.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2006",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2006 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2006():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2006}.csv")  # ONLY the 2006 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2007.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2007",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2007 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2007():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2007}.csv")  # ONLY the 2007 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )


@dp.append_flow(  # dedicated backfill flow: fresh checkpoint, sees 2008.csv as new
    target="workspace.bronze.flights_raw",  # append into the SAME bronze streaming table
    name="flights_raw_backfill_2008",  # one backfill flow per onboarded year
    comment="Incremental backfill of the 2008 ASA file into bronze; exactly-once via this flow's own checkpoint.",
)
def flights_raw_backfill_2008():
    return (
        spark.readStream.format("cloudFiles")  # Auto Loader file source
        .option("cloudFiles.format", "csv")  # the source file is comma-separated
        .option("header", "true")  # the first CSV line holds the column names
        .option("cloudFiles.inferColumnTypes", "false")  # keep every column raw text — bronze never casts
        .option("pathGlobFilter", "{2008}.csv")  # ONLY the 2008 file — must never overlap another flow's glob
        .load(SOURCE_DIR)  # same ASA airlines dataset directory
        .withColumn("_ingest_ts", F.current_timestamp())  # UTC moment this row was loaded
        .withColumn("_source_file", F.col("_metadata.file_path"))  # file each row was read from
    )
