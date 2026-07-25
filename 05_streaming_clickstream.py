# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Streaming Clickstream Aggregation
# MAGIC Reads the Silver clickstream stream and computes windowed engagement metrics
# MAGIC (page views, add-to-carts, checkouts per 5-minute window) with a watermark to handle
# MAGIC late-arriving events, landing results in a Gold table. Runs with
# MAGIC `trigger(availableNow=True)` so it can be scheduled as a normal job task and does not
# MAGIC need an always-on cluster (keeps it free-tier friendly). Switch to
# MAGIC `trigger(processingTime="30 seconds")` only if you want a continuous job.

# COMMAND ----------

CATALOG = "retail_lakehouse"
CHECKPOINT_VOLUME = f"/Volumes/{CATALOG}/landing/checkpoints"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")

from pyspark.sql import functions as F

# COMMAND ----------

clicks = (
    spark.readStream.table(f"{CATALOG}.silver.silver_clickstream")
    .withWatermark("event_ts", "10 minutes")
)

windowed = (
    clicks.groupBy(
        F.window("event_ts", "5 minutes"),
        "event_type"
    )
    .agg(F.count("*").alias("event_count"),
         F.countDistinct("customer_id").alias("unique_customers"))
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "event_type",
        "event_count",
        "unique_customers"
    )
)

# COMMAND ----------

query = (
    windowed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_VOLUME}/gold/clickstream_windowed")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.gold.clickstream_windowed")
)

query.awaitTermination()
print("Clickstream windowed aggregation written to retail_lakehouse.gold.clickstream_windowed")

# COMMAND ----------

display(spark.table(f"{CATALOG}.gold.clickstream_windowed").orderBy(F.desc("window_start")).limit(20))
