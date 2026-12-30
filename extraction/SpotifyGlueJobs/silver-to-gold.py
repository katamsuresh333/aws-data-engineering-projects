import sys
import logging

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# =====================================================
# STEP 1: CONFIGURATION
# =====================================================

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME"]
)

BUCKET = "spotify-data-engineering-project-1"

SOURCE_DATABASE = "spotify_raw_db"
SOURCE_TABLE = "spotify_cleaned_csv"

GOLD_DATABASE = "spotify_gold_db"

SILVER_PATH = (
    f"s3://{BUCKET}/silver/spotify_tracks/"
)

GOLD_PATH = (
    f"s3://{BUCKET}/gold/"
)

QUARANTINE_PATH = (
    f"s3://{BUCKET}/quarantine/invalid_records/"
)


# =====================================================
# STEP 2: INITIALIZE GLUE AND SPARK
# =====================================================

sc = SparkContext.getOrCreate()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(args["JOB_NAME"], args)

logger = logging.getLogger()

logger.info("Spotify Silver to Gold job started")


# =====================================================
# STEP 3: READ SILVER DATA FROM DATA CATALOG
# =====================================================

print("Reading Spotify Silver data...")

source_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    transformation_ctx="silver_source"
)

df = source_dyf.toDF()

print("Silver data count:", df.count())

print("Silver columns:", df.columns)


# =====================================================
# STEP 4: STANDARDIZE COLUMN NAMES
# =====================================================

df = df.toDF(
    *[
        column.strip().lower()
        for column in df.columns
    ]
)

# Remove unwanted index columns

df = df.drop(
    *[
        column for column in df.columns
        if column.startswith("unnamed")
    ]
)


# =====================================================
# STEP 5: DATA TYPE CONVERSION
# =====================================================

df = (
    df
    .withColumn("track_id", F.col("track_id").cast("string"))
    .withColumn("artists", F.col("artists").cast("string"))
    .withColumn("album_name", F.col("album_name").cast("string"))
    .withColumn("track_name", F.col("track_name").cast("string"))
    .withColumn("popularity", F.col("popularity").cast("int"))
    .withColumn("duration_ms", F.col("duration_ms").cast("long"))
    .withColumn("explicit", F.col("explicit").cast("boolean"))
    .withColumn("danceability", F.col("danceability").cast("double"))
    .withColumn("energy", F.col("energy").cast("double"))
    .withColumn("key", F.col("key").cast("int"))
    .withColumn("loudness", F.col("loudness").cast("double"))
    .withColumn("mode", F.col("mode").cast("int"))
    .withColumn("speechiness", F.col("speechiness").cast("double"))
    .withColumn("acousticness", F.col("acousticness").cast("double"))
    .withColumn("instrumentalness", F.col("instrumentalness").cast("double"))
    .withColumn("liveness", F.col("liveness").cast("double"))
    .withColumn("valence", F.col("valence").cast("double"))
    .withColumn("tempo", F.col("tempo").cast("double"))
    .withColumn("time_signature", F.col("time_signature").cast("int"))
    .withColumn("track_genre", F.col("track_genre").cast("string"))
)


# =====================================================
# STEP 6: REMOVE DUPLICATES
# =====================================================

print("Removing duplicate tracks...")

df = df.dropDuplicates(["track_id"])

print("Records after deduplication:", df.count())


# =====================================================
# STEP 7: DATA QUALITY CHECKS
# =====================================================

print("Applying business data quality rules...")

valid_condition = (

    F.col("track_id").isNotNull() &

    (F.trim(F.col("track_id")) != "") &

    F.col("track_genre").isNotNull() &

    (F.trim(F.col("track_genre")) != "") &

    F.col("popularity").between(0, 100) &

    (F.col("duration_ms") > 0) &

    F.col("danceability").between(0, 1) &

    F.col("energy").between(0, 1) &

    (F.col("tempo") > 0) &

    F.col("explicit").isNotNull()

)

valid_df = df.filter(valid_condition)

invalid_df = df.filter(~valid_condition)

print("Valid records:", valid_df.count())

print("Invalid records:", invalid_df.count())


# =====================================================
# STEP 8: SAVE INVALID RECORDS
# =====================================================

print("Saving invalid records...")

if invalid_df.limit(1).count() > 0:

    (
        invalid_df
        .write
        .mode("overwrite")
        .parquet(QUARANTINE_PATH)
    )


# =====================================================
# STEP 9: CREATE GOLD TRACK FACT
# =====================================================

print("Creating Gold Track Fact...")

track_window = Window.partitionBy(
    "track_genre"
).orderBy(
    F.col("popularity").desc()
)

gold_track_fact = (

    valid_df

    .withColumn(
        "duration_minutes",
        F.round(
            F.col("duration_ms") / 60000,
            2
        )
    )

    .withColumn(
        "popularity_rank",
        F.dense_rank().over(track_window)
    )

    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )

)

print("Gold Track Fact count:", gold_track_fact.count())


# =====================================================
# STEP 10: CREATE GOLD GENRE SUMMARY
# =====================================================

print("Creating Gold Genre Summary...")

gold_genre_summary = (

    valid_df

    .groupBy("track_genre")

    .agg(

        F.countDistinct("track_id").alias("total_tracks"),

        F.round(
            F.avg("popularity"), 2
        ).alias("avg_popularity"),

        F.max("popularity").alias("max_popularity"),

        F.min("popularity").alias("min_popularity"),

        F.round(
            F.avg("energy"), 3
        ).alias("avg_energy"),

        F.round(
            F.avg("danceability"), 3
        ).alias("avg_danceability"),

        F.round(
            F.avg("tempo"), 2
        ).alias("avg_tempo"),

        F.round(
            F.avg("valence"), 3
        ).alias("avg_valence")

    )

    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )

)

print("Gold Genre Summary count:", gold_genre_summary.count())


# =====================================================
# STEP 11: CREATE GOLD ARTIST SUMMARY
# =====================================================

print("Creating Gold Artist Summary...")

artist_df = (

    valid_df

    .withColumn(
        "artist_name",
        F.explode(
            F.split(F.col("artists"), ";")
        )
    )

    .withColumn(
        "artist_name",
        F.trim(F.col("artist_name"))
    )

    .filter(
        F.col("artist_name").isNotNull() &
        (F.col("artist_name") != "")
    )

)

gold_artist_summary = (

    artist_df

    .groupBy("artist_name")

    .agg(

        F.countDistinct("track_id").alias("total_tracks"),

        F.round(
            F.avg("popularity"), 2
        ).alias("avg_popularity"),

        F.max("popularity").alias("max_popularity"),

        F.round(
            F.avg("energy"), 3
        ).alias("avg_energy"),

        F.round(
            F.avg("danceability"), 3
        ).alias("avg_danceability")

    )

    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )

)

print("Gold Artist Summary count:", gold_artist_summary.count())


# =====================================================
# STEP 12: CREATE GOLD EXPLICIT SUMMARY
# =====================================================

print("Creating Gold Explicit Summary...")

gold_explicit_summary = (

    valid_df

    .groupBy("explicit")

    .agg(

        F.count("*").alias("total_tracks"),

        F.round(
            F.avg("popularity"), 2
        ).alias("avg_popularity")

    )

)

explicit_window = Window.rowsBetween(
    Window.unboundedPreceding,
    Window.unboundedFollowing
)

gold_explicit_summary = (

    gold_explicit_summary

    .withColumn(
        "all_tracks",
        F.sum("total_tracks").over(explicit_window)
    )

    .withColumn(
        "percentage",
        F.round(
            F.col("total_tracks") * 100 /
            F.col("all_tracks"),
            2
        )
    )

    .drop("all_tracks")

    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )

)


# =====================================================
# STEP 13: FUNCTION TO WRITE GOLD TABLES
# =====================================================

def write_to_catalog(
    dataframe,
    table_name,
    s3_path,
    partition_keys=None
):

    print(f"Writing {table_name}...")

    dynamic_frame = DynamicFrame.fromDF(
        dataframe,
        glueContext,
        table_name
    )

    sink_options = {
        "connection_type": "s3",
        "path": s3_path,
        "enableUpdateCatalog": True,
        "updateBehavior": "UPDATE_IN_DATABASE",
        "transformation_ctx": table_name
    }

    if partition_keys:
        sink_options["partitionKeys"] = partition_keys

    sink = glueContext.getSink(**sink_options)

    sink.setFormat("glueparquet")

    sink.setCatalogInfo(
        catalogDatabase=GOLD_DATABASE,
        catalogTableName=table_name
    )

    sink.writeFrame(dynamic_frame)

    print(f"{table_name} written successfully!")


# =====================================================
# STEP 14: WRITE GOLD TRACK FACT
# =====================================================

write_to_catalog(

    gold_track_fact,

    "gold_track_fact",

    GOLD_PATH + "gold_track_fact/",

    ["track_genre"]

)


# =====================================================
# STEP 15: WRITE GOLD GENRE SUMMARY
# =====================================================

write_to_catalog(

    gold_genre_summary,

    "gold_genre_summary",

    GOLD_PATH + "gold_genre_summary/"

)


# =====================================================
# STEP 16: WRITE GOLD ARTIST SUMMARY
# =====================================================

write_to_catalog(

    gold_artist_summary,

    "gold_artist_summary",

    GOLD_PATH + "gold_artist_summary/"

)


# =====================================================
# STEP 17: WRITE GOLD EXPLICIT SUMMARY
# =====================================================

write_to_catalog(

    gold_explicit_summary,

    "gold_explicit_summary",

    GOLD_PATH + "gold_explicit_summary/"

)


# =====================================================
# STEP 18: JOB COMPLETION
# =====================================================

print("-------------------------------------")

print("SPOTIFY SILVER TO GOLD COMPLETED")

print("-------------------------------------")

print("Track Fact:", gold_track_fact.count())

print("Genre Summary:", gold_genre_summary.count())

print("Artist Summary:", gold_artist_summary.count())

print("Explicit Summary:", gold_explicit_summary.count())

print("Invalid Records:", invalid_df.count())

print("-------------------------------------")

job.commit()