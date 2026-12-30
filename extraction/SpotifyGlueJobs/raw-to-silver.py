import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    when
)
from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    BooleanType
)


# --------------------------------------------------
# STEP 1: JOB INITIALIZATION
# --------------------------------------------------

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "SOURCE_DATABASE",
        "SOURCE_TABLE",
        "SILVER_PATH"
    ]
)

sc = SparkContext.getOrCreate()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# STEP 2: READ RAW DATA FROM DATA CATALOG
# --------------------------------------------------

print("Reading Spotify RAW data...")

raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=args["SOURCE_DATABASE"],
    table_name=args["SOURCE_TABLE"],
    transformation_ctx="raw_source"
)

df = raw_dyf.toDF()

print("RAW record count:", df.count())

print("RAW schema:")

df.printSchema()


# --------------------------------------------------
# STEP 3: CLEAN COLUMN NAMES
# --------------------------------------------------

for old_name in df.columns:

    new_name = old_name.strip().lower()

    if old_name != new_name:

        df = df.withColumnRenamed(
            old_name,
            new_name
        )


# --------------------------------------------------
# STEP 4: REMOVE DUPLICATES
# --------------------------------------------------

if "track_id" in df.columns:

    df = df.dropDuplicates(["track_id"])

print("Duplicates removed")


# --------------------------------------------------
# STEP 5: HANDLE NULL VALUES
# --------------------------------------------------

required_columns = [
    "track_id",
    "track_name"
]

for column_name in required_columns:

    if column_name in df.columns:

        df = df.filter(
            col(column_name).isNotNull()
        )

# Remove blank strings from required columns

for column_name in required_columns:

    if column_name in df.columns:

        df = df.filter(
            trim(col(column_name)) != ""
        )


# --------------------------------------------------
# STEP 6: CLEAN STRING COLUMNS
# --------------------------------------------------

for column_name, data_type in df.dtypes:

    if data_type == "string":

        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )


# --------------------------------------------------
# STEP 7: DATA TYPE CONVERSION
# --------------------------------------------------

integer_columns = [
    "popularity",
    "duration_ms",
    "key",
    "mode",
    "time_signature"
]

double_columns = [
    "danceability",
    "energy",
    "loudness",
    "speechiness",
    "acousticness",
    "instrumentalness",
    "liveness",
    "valence",
    "tempo"
]

for column_name in integer_columns:

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            col(column_name).cast(IntegerType())
        )


for column_name in double_columns:

    if column_name in df.columns:

        df = df.withColumn(
            column_name,
            col(column_name).cast(DoubleType())
        )


if "explicit" in df.columns:

    df = df.withColumn(
        "explicit",
        col("explicit").cast(BooleanType())
    )


# --------------------------------------------------
# STEP 8: DATA QUALITY CHECKS
# --------------------------------------------------

print("Running data quality checks...")

invalid_records = df.filter(
    col("track_id").isNull()
).count()

if invalid_records > 0:

    raise Exception(
        "Data quality failed: Null track IDs found"
    )

print("Data quality checks passed")


# --------------------------------------------------
# STEP 9: FINAL RECORD COUNT
# --------------------------------------------------

silver_count = df.count()

print("SILVER record count:", silver_count)


# --------------------------------------------------
# STEP 10: PARTITION DATA
# --------------------------------------------------

if "track_genre" in df.columns:

    df = df.withColumn(
        "track_genre",
        lower(trim(col("track_genre")))
    )

    df = df.filter(
        col("track_genre").isNotNull()
        & (col("track_genre") != "")
    )


# --------------------------------------------------
# STEP 11: WRITE SILVER DATA AS PARQUET
# --------------------------------------------------

print("Writing SILVER data to S3...")

output_path = args["SILVER_PATH"]

if "track_genre" in df.columns:

    df.write \
        .mode("overwrite") \
        .partitionBy("track_genre") \
        .parquet(output_path)

else:

    df.write \
        .mode("overwrite") \
        .parquet(output_path)


# --------------------------------------------------
# STEP 12: JOB COMPLETION
# --------------------------------------------------

print("Spotify RAW to SILVER transformation completed")

job.commit()