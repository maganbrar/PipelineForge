import os

os.environ["PYSPARK_PYTHON"] = "python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python3"

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ----------------------------------------
# Create Spark Session
# ----------------------------------------

spark = SparkSession.builder \
    .appName("PipelineForge-Silver-Streaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# ----------------------------------------
# Bronze Schema (for reference)
# ----------------------------------------
bronze_schema = StructType([

    StructField("event_id", StringType(), True),

    StructField("user_id", StringType(), True),

    StructField("event_type", StringType(), True),

    StructField("product_id", IntegerType(), True),

    StructField("category", StringType(), True),

    StructField("price", DoubleType(), True),

    StructField("country", StringType(), True),

    StructField("city", StringType(), True),

    StructField("device_type", StringType(), True),

    StructField("timestamp", StringType(), True),

    StructField("session_id", StringType(), True),

    StructField("processed_at", TimestampType(), True)

])
# ----------------------------------------
# Read Bronze Streaming Data
# ----------------------------------------

bronze_df = spark.readStream \
    .schema(bronze_schema) \
    .format("parquet") \
    .load("delta/bronze")

# ----------------------------------------
# Data Cleaning & Transformations
# ----------------------------------------

silver_df = bronze_df \
    .dropDuplicates(["event_id"]) \
    .filter(col("price") > 0) \
    .filter(col("user_id").isNotNull()) \
    .withColumn(
        "event_timestamp",
        to_timestamp(col("timestamp"))
    ) \
    .withColumn(
        "event_date",
        to_date(col("event_timestamp"))
    ) \
    .withColumn(
        "event_hour",
        hour(col("event_timestamp"))
    )

# ----------------------------------------
# Console Monitoring
# ----------------------------------------

console_query = silver_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start()

# ----------------------------------------
# Write Silver Layer
# ----------------------------------------

silver_query = silver_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "delta/silver") \
    .option("checkpointLocation", "checkpoints/silver") \
    .start()

# ----------------------------------------
# Keep Streaming Alive
# ----------------------------------------

spark.streams.awaitAnyTermination()