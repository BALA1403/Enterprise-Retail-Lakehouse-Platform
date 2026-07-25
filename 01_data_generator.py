# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Synthetic Retail Data Generator
# MAGIC Generates Customers, Products (dimensions) and Orders, Inventory, Clickstream (facts),
# MAGIC and lands them as files in a Unity Catalog Volume so Auto Loader / Structured Streaming
# MAGIC can pick them up downstream. Safe to re-run: `init` mode (re)creates dimensions and a
# MAGIC first batch of facts; `incremental` mode only appends new fact batches, simulating a
# MAGIC live retail system.

# COMMAND ----------

dbutils.widgets.dropdown("mode", "init", ["init", "incremental"])
mode = dbutils.widgets.get("mode")

CATALOG = "retail_lakehouse"
LANDING_VOLUME = f"/Volumes/{CATALOG}/landing/raw"

import random
import json
import uuid
from datetime import datetime, timedelta

random.seed()

# COMMAND ----------

# MAGIC %md ## Dimension: Customers

# COMMAND ----------

FIRST_NAMES = ["Aarav", "Priya", "Rahul", "Ananya", "Vikram", "Sara", "Karthik", "Meera",
               "Rohan", "Divya", "Arjun", "Kavya", "Nikhil", "Isha", "Sanjay", "Neha"]
LAST_NAMES = ["Sharma", "Iyer", "Reddy", "Nair", "Menon", "Gupta", "Rao", "Pillai",
              "Verma", "Krishnan"]
CITIES = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata", "Kochi"]

def generate_customers(n=500):
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "customer_id": i,
            "first_name": random.choice(FIRST_NAMES),
            "last_name": random.choice(LAST_NAMES),
            "email": f"customer{i}@example.com",
            "city": random.choice(CITIES),
            "signup_date": (datetime(2023, 1, 1) + timedelta(days=random.randint(0, 900))).strftime("%Y-%m-%d"),
            "loyalty_tier": random.choice(["Bronze", "Silver", "Gold", "Platinum"]),
            "updated_at": datetime.utcnow().isoformat()
        })
    return rows

# COMMAND ----------

# MAGIC %md ## Dimension: Products

# COMMAND ----------

CATEGORIES = {
    "Electronics": ["Wireless Earbuds", "Smart Watch", "Bluetooth Speaker", "Power Bank", "Laptop Stand"],
    "Grocery": ["Basmati Rice 5kg", "Olive Oil 1L", "Green Tea Pack", "Almonds 500g", "Honey 250g"],
    "Fashion": ["Cotton T-Shirt", "Running Shoes", "Denim Jacket", "Formal Shirt", "Backpack"],
    "Home": ["Non-stick Pan", "LED Desk Lamp", "Cotton Bedsheet", "Water Bottle", "Storage Box"]
}

def generate_products():
    rows = []
    pid = 1
    for cat, items in CATEGORIES.items():
        for item in items:
            rows.append({
                "product_id": pid,
                "product_name": item,
                "category": cat,
                "unit_price": round(random.uniform(150, 5000), 2),
                "reorder_threshold": random.randint(20, 50),
                "updated_at": datetime.utcnow().isoformat()
            })
            pid += 1
    return rows

# COMMAND ----------

# MAGIC %md ## Fact: Orders (new batch each run)

# COMMAND ----------

def generate_orders(batch_id, n_customers=500, n_products=20, n=200):
    rows = []
    for _ in range(n):
        rows.append({
            "order_id": str(uuid.uuid4()),
            "customer_id": random.randint(1, n_customers),
            "product_id": random.randint(1, n_products),
            "quantity": random.randint(1, 5),
            "order_status": random.choices(
                ["COMPLETED", "CANCELLED", "RETURNED"], weights=[85, 10, 5])[0],
            "order_ts": (datetime.utcnow() - timedelta(minutes=random.randint(0, 1440))).isoformat(),
            "batch_id": batch_id
        })
    return rows

# COMMAND ----------

# MAGIC %md ## Fact: Inventory snapshot (updates existing stock levels)

# COMMAND ----------

def generate_inventory(n_products=20):
    rows = []
    for pid in range(1, n_products + 1):
        rows.append({
            "product_id": pid,
            "warehouse": random.choice(["WH-CHN", "WH-BLR", "WH-MUM", "WH-DEL"]),
            "stock_qty": random.randint(0, 200),
            "snapshot_ts": datetime.utcnow().isoformat()
        })
    return rows

# COMMAND ----------

# MAGIC %md ## Fact: Clickstream (streaming-style small JSON batches)

# COMMAND ----------

def generate_clickstream(n_customers=500, n_products=20, n=500):
    events = []
    for _ in range(n):
        events.append({
            "event_id": str(uuid.uuid4()),
            "customer_id": random.randint(1, n_customers),
            "product_id": random.randint(1, n_products),
            "event_type": random.choices(
                ["page_view", "add_to_cart", "checkout", "search"], weights=[60, 20, 10, 10])[0],
            "event_ts": datetime.utcnow().isoformat()
        })
    return events

# COMMAND ----------

# MAGIC %md ## Write helper — lands each batch as its own file so Auto Loader sees new files

# COMMAND ----------

def write_json_lines(rows, path):
    dbutils.fs.mkdirs(path)
    fname = f"{path}/part-{uuid.uuid4().hex}.json"
    content = "\n".join(json.dumps(r) for r in rows)
    dbutils.fs.put(fname, content, overwrite=True)
    print(f"Wrote {len(rows)} rows -> {fname}")

# COMMAND ----------

n_products_total = sum(len(v) for v in CATEGORIES.values())
batch_id = datetime.utcnow().strftime("%Y%m%d%H%M%S")

if mode == "init":
    write_json_lines(generate_customers(500), f"{LANDING_VOLUME}/customers")
    write_json_lines(generate_products(), f"{LANDING_VOLUME}/products")

write_json_lines(generate_orders(batch_id, n_products=n_products_total),
                  f"{LANDING_VOLUME}/orders")
write_json_lines(generate_inventory(n_products=n_products_total),
                  f"{LANDING_VOLUME}/inventory")
write_json_lines(generate_clickstream(n_products=n_products_total),
                  f"{LANDING_VOLUME}/clickstream")

print(f"Data generation complete. mode={mode}, batch_id={batch_id}")
