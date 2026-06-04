import os

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
# ----------------------------------------
# Create Spark Session
# ----------------------------------------

spark = SparkSession.builder \
    .appName("PipelineForge-Bronze-Streaming") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------
# Define Event Schema
# ----------------------------------------

event_schema = StructType([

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

    StructField("session_id", StringType(), True)

])

# ----------------------------------------
# Read Stream From Kafka
# ----------------------------------------

kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "user_events") \
    .option("startingOffsets", "latest") \
    .load()

# ----------------------------------------
# Convert Kafka Value To String
# ----------------------------------------

json_df = kafka_df.selectExpr("CAST(value AS STRING)")

# ----------------------------------------
# Parse JSON Data
# ----------------------------------------

parsed_df = json_df.select(
    from_json(
        col("value"),
        event_schema
    ).alias("data")
).select("data.*")

# ----------------------------------------
# Add Processing Timestamp
# ----------------------------------------

bronze_df = parsed_df.withColumn(
    "processed_at",
    current_timestamp()
)

# ----------------------------------------
# Console Output For Monitoring
# ----------------------------------------

console_query = bronze_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start()

# ----------------------------------------
# Write Stream To Bronze Layer
# ----------------------------------------

bronze_query = bronze_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "delta/bronze") \
    .option("checkpointLocation", "checkpoints/bronze") \
    .start()

# ----------------------------------------
# Keep Stream Running
# ----------------------------------------

spark.streams.awaitAnyTermination()