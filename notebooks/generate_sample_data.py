# Databricks notebook source
# MAGIC %md
# MAGIC # Sample Data Generator
# MAGIC
# MAGIC Generates realistic sample JSON files simulating Kafka-sourced data
# MAGIC landing in DBFS. Run this before triggering the bronze pipeline
# MAGIC to have data ready for ingestion.
# MAGIC
# MAGIC In a real setup, Kafka Connect or a Spark structured streaming job
# MAGIC writes Kafka messages to DBFS/S3 — this script simulates that landing zone.

# COMMAND ----------

import json
import random
from datetime import datetime, timedelta
from pyspark.sql import functions as F

# COMMAND ----------

BASE_PATH  = "dbfs:/dlt-meta-demo/landing"
NUM_ORDERS = 500
NUM_CUSTS  = 100
NUM_INV    = 50

random.seed(42)

def rand_ts(days_back=30):
    base = datetime.now() - timedelta(days=random.randint(0, days_back))
    return base.strftime("%Y-%m-%dT%H:%M:%S")

# COMMAND ----------

# MAGIC %md ## Generate Orders

# COMMAND ----------

statuses = ["PLACED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]
products = [f"PROD_{i:04d}" for i in range(1, 51)]
customers = [f"CUST_{i:04d}" for i in range(1, NUM_CUSTS + 1)]

orders = []
for i in range(1, NUM_ORDERS + 1):
    orders.append({
        "order_id":     f"ORD_{i:06d}",
        "customer_id":  random.choice(customers),
        "product_id":   random.choice(products),
        "quantity":     random.randint(1, 20),
        "unit_price":   round(random.uniform(5.0, 500.0), 2),
        "order_status": random.choice(statuses),
        "order_date":   rand_ts(60)[:10],
        "updated_at":   rand_ts(5)
    })

orders_df = spark.createDataFrame(orders)
(orders_df.coalesce(1)
    .write.mode("overwrite").json(f"{BASE_PATH}/orders"))

print(f"[DataGen] Written {NUM_ORDERS} orders to {BASE_PATH}/orders")

# COMMAND ----------

# MAGIC %md ## Generate Customers

# COMMAND ----------

countries  = ["US", "UK", "DE", "FR", "JP", "AU", "CA", "IN"]
segments   = ["Premium", "Standard", "Budget", "Enterprise"]
first_names = ["Alice","Bob","Carol","David","Eva","Frank","Grace","Hiro","Isla","Jake"]
last_names  = ["Smith","Johnson","Lee","Patel","Kim","Garcia","Brown","Wilson","Taylor","Clark"]

cust_records = []
for i in range(1, NUM_CUSTS + 1):
    fn = random.choice(first_names)
    ln = random.choice(last_names)
    cust_records.append({
        "customer_id": f"CUST_{i:04d}",
        "first_name":  fn,
        "last_name":   ln,
        "email":       f"{fn.lower()}.{ln.lower()}{i}@example.com",
        "country":     random.choice(countries),
        "segment":     random.choice(segments),
        "updated_at":  rand_ts(10)
    })

custs_df = spark.createDataFrame(cust_records)
(custs_df.coalesce(1)
    .write.mode("overwrite").json(f"{BASE_PATH}/customers"))

print(f"[DataGen] Written {NUM_CUSTS} customers to {BASE_PATH}/customers")

# COMMAND ----------

# MAGIC %md ## Generate Inventory

# COMMAND ----------

warehouses = [f"WH_{i:02d}" for i in range(1, 6)]

inv_records = []
for pid in products[:NUM_INV]:
    for wid in warehouses:
        inv_records.append({
            "product_id":       pid,
            "warehouse_id":     wid,
            "quantity_on_hand": random.randint(0, 1000),
            "reorder_level":    random.randint(10, 100),
            "last_updated":     rand_ts(2)
        })

inv_df = spark.createDataFrame(inv_records)
(inv_df.coalesce(1)
    .write.mode("overwrite").json(f"{BASE_PATH}/inventory"))

print(f"[DataGen] Written {len(inv_records)} inventory records ({NUM_INV} products × {len(warehouses)} warehouses)")

# COMMAND ----------

# MAGIC %md ## Verify

# COMMAND ----------

for topic in ["orders", "customers", "inventory"]:
    count = spark.read.json(f"{BASE_PATH}/{topic}").count()
    print(f"  {topic}: {count} records at {BASE_PATH}/{topic}")
