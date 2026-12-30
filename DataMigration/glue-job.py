import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsglue.dynamicframe import DynamicFrame

from pyspark.context import SparkContext
from pyspark.sql.functions import col, trim, when

# ------------------------------------------------
# STEP 1: INITIALIZE GLUE
# ------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(args['JOB_NAME'], args)


# ------------------------------------------------
# STEP 2: CONFIGURATION
# ------------------------------------------------

SOURCE_DATABASE = "migration_raw_db"

TARGET_DATABASE = "migration_silver_db"

BUCKET = "data-migration-suresh"

TABLES = [
    "customers",
    "orders",
    "order_items",
    "payments",
    "products"
]


# ------------------------------------------------
# STEP 3: PROCESS EACH TABLE
# ------------------------------------------------

for table_name in TABLES:

    print(f"Processing table: {table_name}")

    # Read from Glue Data Catalog

    source_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=SOURCE_DATABASE,
        table_name=table_name,
        transformation_ctx=f"source_{table_name}"
    )

    # Convert DynamicFrame to DataFrame

    df = source_dyf.toDF()

    print("Source count:", df.count())

    # Remove duplicate records

    df = df.dropDuplicates()

    # Clean empty strings in string columns

    for column_name, data_type in df.dtypes:

        if data_type == "string":

            df = df.withColumn(
                column_name,
                when(
                    trim(col(column_name)) == "",
                    None
                ).otherwise(trim(col(column_name)))
            )

    print("Transformed count:", df.count())

    # Convert DataFrame to DynamicFrame

    silver_dyf = DynamicFrame.fromDF(
        df,
        glueContext,
        f"silver_{table_name}"
    )

    # ------------------------------------------------
    # STEP 4: WRITE TO SILVER S3
    # ------------------------------------------------

    silver_sink = glueContext.getSink(
        connection_type="s3",
        path=f"s3://{BUCKET}/silver/{table_name}/",
        enableUpdateCatalog=True,
        updateBehavior="UPDATE_IN_DATABASE",
        transformation_ctx=f"sink_{table_name}"
    )

    silver_sink.setFormat("glueparquet")

    silver_sink.setCatalogInfo(
        catalogDatabase=TARGET_DATABASE,
        catalogTableName=table_name
    )

    silver_sink.writeFrame(silver_dyf)

    print(f"Successfully processed: {table_name}")


# ------------------------------------------------
# STEP 5: COMMIT JOB
# ------------------------------------------------

job.commit()