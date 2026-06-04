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
    .appName("PipelineForge-Gold-Streaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------------------
# Silver Schema
# ----------------------------------------

silver_schema = StructType([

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

    StructField("processed_at", TimestampType(), True),

    StructField("event_timestamp", TimestampType(), True),

    StructField("event_date", DateType(), True),

    StructField("event_hour", IntegerType(), True)

])

# # ----------------------------------------
# # Read Silver Stream
# # ----------------------------------------

# silver_df = spark.readStream \
#     .schema(silver_schema) \
#     .format("parquet") \
#     .load("delta/silver")

# # ----------------------------------------
# # Gold Aggregations
# # ----------------------------------------
# gold_df = silver_df \
#     .withWatermark("event_timestamp", "10 minutes") \
#     .groupBy(

#         window(col("event_timestamp"), "10 minutes"),

#         col("category")

#     ).agg(

#         count("*").alias("total_events"),

#         sum("price").alias("total_revenue"),

#         avg("price").alias("avg_price"),

#         approx_count_distinct("user_id").alias("unique_users")

#     )

# # ----------------------------------------
# # Console Output
# # ----------------------------------------

# console_query = gold_df.writeStream \
#     .format("console") \
#     .outputMode("complete") \
#     .option("truncate", False) \
#     .start()

# # ----------------------------------------
# # Write Gold Layer
# # ----------------------------------------

# gold_query = gold_df.writeStream \
#     .format("parquet") \
#     .outputMode("append") \
#     .option("path", "delta/gold") \
#     .option("checkpointLocation", "checkpoints/gold") \
#     .start()

# # ----------------------------------------
# # Keep Streaming Alive
# # ----------------------------------------

# spark.streams.awaitAnyTermination() 

# ----------------------------------------
# Read Silver Data
# ----------------------------------------

silver_df = spark.read.parquet("delta/silver")

print("\nReading Silver Layer...")
print(f"Total Silver Records: {silver_df.count()}")

# ----------------------------------------
# Gold Aggregations
# ----------------------------------------

gold_df = silver_df.groupBy(
    "event_date",
    "event_hour",
    "category"
).agg(
    count("*").alias("total_events"),
    sum("price").alias("total_revenue"),
    avg("price").alias("avg_price"),
    approx_count_distinct("user_id").alias("unique_users")
)

# ----------------------------------------
# Show Results
# ----------------------------------------

print("\nGold Aggregations Preview:")

gold_df.orderBy(
    col("event_date").desc(),
    col("event_hour").desc()
).show(50, truncate=False)

# ----------------------------------------
# Save Gold Layer
# ----------------------------------------

gold_df.write \
    .mode("overwrite") \
    .parquet("delta/gold")

print("\nGold Layer Successfully Written!")

print(f"Total Gold Records: {gold_df.count()}")

# ----------------------------------------
# Stop Spark
# ----------------------------------------

spark.stop()