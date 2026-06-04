import os

os.environ["PYSPARK_PYTHON"] = "python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python3"


from pyspark.sql import SparkSession
import pandas as pd
import snowflake.connector

# Read Gold Layer
spark = SparkSession.builder.getOrCreate()

gold_df = spark.read.parquet("delta/gold")

print("Gold Records:", gold_df.count())

# Convert to Pandas
rows = gold_df.collect()
# Snowflake Connection
conn = snowflake.connector.connect(
    user="brarmagan",
    password="Avni7017754963",
    account="GCJRLDU-BX78737",
    warehouse="COMPUTE_WH",
    database="PIPELINEFORGE",
    schema="ANALYTICS"
)

cursor = conn.cursor()

# Clear existing data
cursor.execute("TRUNCATE TABLE AGG_HOURLY_REVENUE")

# Insert records
for  row in rows:

    cursor.execute(
        """
        INSERT INTO AGG_HOURLY_REVENUE
        (
            EVENT_DATE,
            EVENT_HOUR,
            CATEGORY,
            TOTAL_EVENTS,
            TOTAL_REVENUE,
            AVG_PRICE,
            UNIQUE_USERS
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s)
        """,
        (
            str(row["event_date"]),
            int(row["event_hour"]),
            row["category"],
            int(row["total_events"]),
            float(row["total_revenue"]),
            float(row["avg_price"]),
            int(row["unique_users"])
        )
    )

conn.commit()

print("Data Loaded Successfully!")

cursor.close()
conn.close()