# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver Layer (Delta Live Tables)
# MAGIC This notebook is meant to be the **source notebook of a DLT pipeline**, not run directly
# MAGIC as a normal notebook. Configure the pipeline with:
# MAGIC - Catalog: `retail_lakehouse`
# MAGIC - Target schema: `silver`
# MAGIC - Pipeline mode: Triggered
# MAGIC
# MAGIC Implements data-quality expectations (`expect` / `expect_or_drop`), dedup, and
# MAGIC SCD Type 1 dimension handling via `dlt.apply_changes`.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

CATALOG = "retail_lakehouse"

# COMMAND ----------

# MAGIC %md ## Bronze views (read from bronze tables produced by Auto Loader)

# COMMAND ----------

@dlt.view
def bronze_customers_v():
    return spark.readStream.table(f"{CATALOG}.bronze.customers")

@dlt.view
def bronze_products_v():
    return spark.readStream.table(f"{CATALOG}.bronze.products")

@dlt.view
def bronze_orders_v():
    return spark.readStream.table(f"{CATALOG}.bronze.orders")

@dlt.view
def bronze_inventory_v():
    return spark.readStream.table(f"{CATALOG}.bronze.inventory")

# COMMAND ----------

# MAGIC %md ## Silver dimensions — SCD Type 1 (apply_changes overwrites on key)

# COMMAND ----------

dlt.create_streaming_table("silver_customers")

dlt.apply_changes(
    target="silver_customers",
    source="bronze_customers_v",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1
)

dlt.create_streaming_table("silver_products")

dlt.apply_changes(
    target="silver_products",
    source="bronze_products_v",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1
)

# COMMAND ----------

# MAGIC %md ## Silver facts — data-quality expectations + dedup + MERGE-style CDC

# COMMAND ----------

@dlt.table(name="silver_orders")
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_quantity", "quantity > 0")
@dlt.expect("valid_customer_ref", "customer_id IS NOT NULL")
@dlt.expect("valid_product_ref", "product_id IS NOT NULL")
def silver_orders():
    df = dlt.read_stream("bronze_orders_v")
    return (
        df.dropDuplicates(["order_id"])
          .withColumn("order_ts", F.to_timestamp("order_ts"))
          .withColumn("order_amount",
                      F.col("quantity").cast("double"))  # joined to price in gold layer
    )

# COMMAND ----------

dlt.create_streaming_table("silver_inventory")

dlt.apply_changes(
    target="silver_inventory",
    source="bronze_inventory_v",
    keys=["product_id", "warehouse"],
    sequence_by=F.col("snapshot_ts"),
    stored_as_scd_type=1
)

# COMMAND ----------

# MAGIC %md ## Silver clickstream — schema/quality checks for a noisy event stream

# COMMAND ----------

@dlt.table(name="silver_clickstream")
@dlt.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dlt.expect_or_drop("valid_event_type",
                     "event_type IN ('page_view', 'add_to_cart', 'checkout', 'search')")
@dlt.expect("valid_event_ts", "event_ts IS NOT NULL")
def silver_clickstream():
    return (
        spark.readStream.table(f"{CATALOG}.bronze.clickstream")
        .dropDuplicates(["event_id"])
        .withColumn("event_ts", F.to_timestamp("event_ts"))
    )
