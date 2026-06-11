# Databricks notebook source
# MAGIC %md
# MAGIC # DLT Meta — Onboarding Script
# MAGIC
# MAGIC Run this notebook **once** (or whenever specs change) to:
# MAGIC 1. Read the bronze and silver DataflowSpec JSON files
# MAGIC 2. Write them into Delta config tables (`bronze_dataflowspec`, `silver_dataflowspec`)
# MAGIC 3. The generic DLT pipelines then read from these tables at runtime
# MAGIC
# MAGIC In production, the dlt-meta CLI handles this. This notebook is a
# MAGIC transparent, manual equivalent so you can see exactly what happens.

# COMMAND ----------

import json
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, MapType
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md ## Config

# COMMAND ----------

CATALOG       = "main"            # Change to your Unity Catalog catalog name
SCHEMA        = "dlt_meta_config" # Config schema — separate from bronze/silver
BRONZE_SPEC   = "/Workspace/dlt-meta-demo/dataflowspec/bronze_dataflowspec.json"
SILVER_SPEC   = "/Workspace/dlt-meta-demo/dataflowspec/silver_dataflowspec.json"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.retail_bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.retail_silver")

print(f"[Onboarding] Catalog: {CATALOG}, Config Schema: {SCHEMA}")

# COMMAND ----------

# MAGIC %md ## Load and write Bronze DataflowSpec

# COMMAND ----------

with open(BRONZE_SPEC, "r") as f:
    bronze_specs = json.load(f)

# Convert to DataFrame — each spec stored as a JSON string column
# (DLT Meta stores the full spec as a serialized JSON blob per row)
bronze_rows = [
    {
        "data_flow_id":    s["data_flow_id"],
        "data_flow_group": s["data_flow_group"],
        "spec_json":       json.dumps(s)
    }
    for s in bronze_specs
]

bronze_df = spark.createDataFrame(bronze_rows)

(bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.bronze_dataflowspec"))

print(f"[Onboarding] Written {len(bronze_rows)} bronze specs to {CATALOG}.{SCHEMA}.bronze_dataflowspec")
display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_dataflowspec"))

# COMMAND ----------

# MAGIC %md ## Load and write Silver DataflowSpec

# COMMAND ----------

with open(SILVER_SPEC, "r") as f:
    silver_specs = json.load(f)

silver_rows = [
    {
        "data_flow_id":    s["data_flow_id"],
        "data_flow_group": s["data_flow_group"],
        "source_table":    s["source_table_name"],
        "target_table":    s["silver_table_name"],
        "scd_type":        str(s.get("silver_cdc_apply_changes", {}).get("scd_type", "none"))
                           if s.get("silver_cdc_apply_changes") else "none",
        "spec_json":       json.dumps(s)
    }
    for s in silver_specs
]

silver_df = spark.createDataFrame(silver_rows)

(silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.silver_dataflowspec"))

print(f"[Onboarding] Written {len(silver_rows)} silver specs to {CATALOG}.{SCHEMA}.silver_dataflowspec")
display(spark.table(f"{CATALOG}.{SCHEMA}.silver_dataflowspec"))

# COMMAND ----------

# MAGIC %md ## Summary
# MAGIC
# MAGIC | Table | Specs Loaded |
# MAGIC |---|---|
# MAGIC | bronze_dataflowspec | orders_raw, customers_raw, inventory_raw |
# MAGIC | silver_dataflowspec | orders_cleansed (SCD2), customers_cleansed (SCD1), inventory_cleansed (SCD1) |
# MAGIC
# MAGIC **Next step:** Configure and run `bronze_pipeline.py` and `silver_pipeline.py` as DLT pipelines in Databricks.
# MAGIC Set pipeline parameter `pipeline.group = retail_bronze` / `retail_silver`.
