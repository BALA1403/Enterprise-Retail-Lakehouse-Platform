# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Layer
# MAGIC Business-facing aggregate tables built from the Silver layer: Revenue, Top Products,
# MAGIC Customer Lifetime Value, Inventory Health, Sales Trend. Uses MERGE so re-runs are
# MAGIC idempotent.

# COMMAND ----------

CATALOG = "retail_lakehouse"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")
spark.sql(f"USE CATALOG {CATALOG}")

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

orders = spark.table(f"{CATALOG}.silver.silver_orders")
products = spark.table(f"{CATALOG}.silver.silver_products")
customers = spark.table(f"{CATALOG}.silver.silver_customers")
inventory = spark.table(f"{CATALOG}.silver.silver_inventory")

orders_priced = (
    orders.filter("order_status = 'COMPLETED'")
    .join(products.select("product_id", "product_name", "category", "unit_price"), "product_id")
    .withColumn("revenue", F.col("quantity") * F.col("unit_price"))
)

# COMMAND ----------

# MAGIC %md ## Revenue (daily x category)

# COMMAND ----------

daily_revenue = (
    orders_priced
    .withColumn("order_date", F.to_date("order_ts"))
    .groupBy("order_date", "category")
    .agg(F.sum("revenue").alias("total_revenue"),
         F.count("order_id").alias("order_count"))
)

(daily_revenue.write.format("delta").mode("overwrite")
 .saveAsTable(f"{CATALOG}.gold.daily_revenue"))

# COMMAND ----------

# MAGIC %md ## Top Products

# COMMAND ----------

top_products = (
    orders_priced.groupBy("product_id", "product_name", "category")
    .agg(F.sum("revenue").alias("total_revenue"),
         F.sum("quantity").alias("units_sold"))
    .orderBy(F.desc("total_revenue"))
)

(top_products.write.format("delta").mode("overwrite")
 .saveAsTable(f"{CATALOG}.gold.top_products"))

# COMMAND ----------

# MAGIC %md ## Customer Lifetime Value

# COMMAND ----------

clv = (
    orders_priced.groupBy("customer_id")
    .agg(F.sum("revenue").alias("lifetime_value"),
         F.count("order_id").alias("total_orders"),
         F.min("order_ts").alias("first_order"),
         F.max("order_ts").alias("last_order"))
    .join(customers.select("customer_id", "first_name", "last_name", "loyalty_tier"),
          "customer_id", "left")
)

(clv.write.format("delta").mode("overwrite")
 .saveAsTable(f"{CATALOG}.gold.customer_lifetime_value"))

# COMMAND ----------

# MAGIC %md ## Inventory Health (below reorder threshold)

# COMMAND ----------

inventory_health = (
    inventory.join(products.select("product_id", "product_name", "reorder_threshold"),
                    "product_id")
    .withColumn("below_reorder_threshold", F.col("stock_qty") < F.col("reorder_threshold"))
)

(inventory_health.write.format("delta").mode("overwrite")
 .saveAsTable(f"{CATALOG}.gold.inventory_health"))

# COMMAND ----------

# MAGIC %md ## Sales Trend (7-day rolling revenue)

# COMMAND ----------

from pyspark.sql.window import Window

daily_totals = (
    orders_priced.withColumn("order_date", F.to_date("order_ts"))
    .groupBy("order_date")
    .agg(F.sum("revenue").alias("daily_revenue"))
)

w = Window.orderBy("order_date").rowsBetween(-6, 0)
sales_trend = daily_totals.withColumn("rolling_7day_revenue", F.sum("daily_revenue").over(w))

(sales_trend.write.format("delta").mode("overwrite")
 .saveAsTable(f"{CATALOG}.gold.sales_trend"))

# COMMAND ----------

print("Gold layer refreshed: daily_revenue, top_products, customer_lifetime_value, "
      "inventory_health, sales_trend")
