# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze Layer via Auto Loader
# MAGIC Ingests every entity landed in the Volume into a Bronze Delta table, using `cloudFiles`
# MAGIC (Auto Loader) with schema inference + evolution. Runs in `availableNow` (batch) trigger
# MAGIC mode so it stays on the free tier — no always-on cluster required.

# COMMAND ----------

CATALOG = "retail_lakehouse"
LANDING_VOLUME = f"/Volumes/{CATALOG}/landing/raw"
CHECKPOINT_VOLUME = f"/Volumes/{CATALOG}/landing/checkpoints"

spark.sql(f"USE CATALOG {CATALOG}")

ENTITIES = ["customers", "products", "orders", "inventory", "clickstream"]

# COMMAND ----------

def ingest_to_bronze(entity):
    source_path = f"{LANDING_VOLUME}/{entity}"
    checkpoint_path = f"{CHECKPOINT_VOLUME}/bronze/{entity}"
    schema_path = f"{CHECKPOINT_VOLUME}/bronze_schemas/{entity}"
    target_table = f"{CATALOG}.bronze.{entity}"

    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(source_path)
        .withColumn("_ingested_at", spark.sql("select current_timestamp()").collect()[0][0])
    )

    query = (
        df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()
    count = spark.table(target_table).count()
    print(f"[{entity}] -> {target_table}: {count} total rows")

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS retail_lakehouse.bronze")

for entity in ENTITIES:
    ingest_to_bronze(entity)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quick sanity check

# COMMAND ----------

for entity in ENTITIES:
    display(spark.table(f"{CATALOG}.bronze.{entity}").limit(5))
