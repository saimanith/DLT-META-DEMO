# DLT Meta Demo — Metadata-Driven Spark Declarative Pipelines

A hands-on implementation of [DLT Meta](https://github.com/databrickslabs/dlt-meta) — the Databricks Labs framework
that replaces per-dataset pipeline code with a single generic pipeline driven by JSON metadata.

> Built to understand how metadata-driven ingestion compares to the traditional
> "one pipeline per data product" approach common in large-scale retail/inventory platforms.

---

## The Problem This Solves

In a traditional Databricks DLT setup, each data product gets its own pipeline file:

```
pipelines/
  orders_pipeline.py       # hardcoded schema, SCD logic, expectations
  customers_pipeline.py    # same pattern, duplicated
  inventory_pipeline.py    # same pattern, duplicated
  returns_pipeline.py      # ... and so on for every new source
```

Every new Kafka topic or data source = new pipeline file + new workflow.
Schema changes require code edits. SCD logic is scattered and inconsistent.

**DLT Meta flips this:**

```
dataflowspec/
  bronze_dataflowspec.json   ← define ALL sources here
  silver_dataflowspec.json   ← schema, quality rules, SCD type — all config

pipelines/
  bronze_pipeline.py         ← one file, handles everything
  silver_pipeline.py         ← one file, handles everything
```

New data source = new JSON entry. No pipeline code touched.

---

## Architecture

```
Kafka Topics (simulated via DBFS landing zone)
        │
        ▼
┌─────────────────────────────────────────────────────┐
│              bronze_pipeline.py (generic)           │
│  Reads bronze_dataflowspec.json at runtime          │
│  Dynamically registers streaming tables via         │
│  Auto Loader for each spec entry                    │
│  → orders_raw (all strings, full payload)           │
│  → customers_raw                                    │
│  → inventory_raw                                    │
└─────────────────────────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────┐
│              silver_pipeline.py (generic)           │
│  Reads silver_dataflowspec.json at runtime          │
│  Per spec:                                          │
│  1. Staging view: cast schema + inject metadata     │
│  2. DLT Expectations: expect_or_drop/fail           │
│  3. apply_changes: SCD Type 1 or Type 2             │
│  → orders_cleansed     (SCD Type 2, history)        │
│  → customers_cleansed  (SCD Type 1, latest wins)    │
│  → inventory_cleansed  (SCD Type 1, latest wins)    │
└─────────────────────────────────────────────────────┘
        │
        ▼
  Consumption layer (views / metric views on top of silver)
```

---

## Project Structure

```
dlt-meta-demo/
├── dataflowspec/
│   ├── bronze_dataflowspec.json   # Source paths, reader options, bronze quality rules
│   └── silver_dataflowspec.json   # Schema, DQ expectations, SCD config per table
│
├── pipelines/
│   ├── bronze_pipeline.py         # Generic bronze DLT pipeline (Auto Loader)
│   └── silver_pipeline.py         # Generic silver DLT pipeline (schema + SCD)
│
├── notebooks/
│   ├── onboarding.py              # Loads DataflowSpec JSON → Delta config tables
│   └── generate_sample_data.py    # Generates sample Kafka-like JSON landing data
│
├── pipeline_config.json           # DLT pipeline settings (use in Databricks UI or CLI)
└── README.md
```

---

## DataflowSpec — The Heart of DLT Meta

### Bronze Spec (`bronze_dataflowspec.json`)

Each entry defines one source → one bronze table:

```json
{
  "data_flow_id": "1",
  "data_flow_group": "retail_bronze",
  "source_system": "kafka",
  "source_format": "cloudFiles",
  "source_details": {
    "path": "dbfs:/dlt-meta-demo/landing/orders",
    "cloudFiles.format": "json",
    "cloudFiles.schemaLocation": "dbfs:/dlt-meta-demo/schema/orders"
  },
  "bronze_table_name": "orders_raw",
  "bronze_data_quality_expectations": {
    "expect_or_drop": { "valid_payload": "value IS NOT NULL" }
  }
}
```

### Silver Spec (`silver_dataflowspec.json`)

Each entry defines schema, quality rules, and SCD behavior:

```json
{
  "data_flow_id": "1",
  "data_flow_group": "retail_silver",
  "source_table_name": "orders_raw",
  "silver_table_name": "orders_cleansed",
  "silver_schema": {
    "fields": [
      { "name": "order_id", "type": "string", "nullable": false },
      { "name": "customer_id", "type": "string", "nullable": false },
      { "name": "quantity", "type": "integer", "nullable": true },
      { "name": "updated_at", "type": "timestamp", "nullable": true }
    ]
  },
  "silver_data_quality_expectations": {
    "expect_or_drop": { "valid_order_id": "order_id IS NOT NULL" },
    "expect_or_fail": {
      "valid_status": "order_status IN ('PLACED','SHIPPED','DELIVERED')"
    }
  },
  "silver_cdc_apply_changes": {
    "keys": ["order_id"],
    "sequence_by": "updated_at",
    "scd_type": "2"
  }
}
```

**To add a new data product:** add a new entry to each JSON. Pipelines pick it up on next run.

---

## Traditional vs DLT Meta — Side by Side

| Concern               | Traditional (per-product pipelines)    | DLT Meta                                   |
| --------------------- | -------------------------------------- | ------------------------------------------ |
| New data source       | New `.py` pipeline file + new workflow | New JSON config entry                      |
| Schema definition     | Hardcoded in pipeline code             | `silver_schema` block in spec              |
| SCD Type 1 / 2        | Coded per pipeline                     | `scd_type: "1"` or `"2"` in spec           |
| Data quality rules    | Scattered across pipeline files        | `silver_data_quality_expectations` in spec |
| Onboarding time       | Hours to days (code + review + deploy) | Minutes (edit JSON + re-onboard)           |
| Standards consistency | Varies per engineer                    | Enforced by the generic pipeline           |
| Non-engineer changes  | Requires Python/Spark knowledge        | JSON config only                           |

---

## Getting Started

### Prerequisites

- Databricks workspace with Unity Catalog enabled
- DBR 13.3 LTS or above
- DLT (Lakeflow Declarative Pipelines) enabled

### Step 1 — Upload notebooks to Databricks Workspace

Upload the contents of this repo to `/Workspace/dlt-meta-demo/` in your Databricks workspace.

### Step 2 — Generate sample data

Run `notebooks/generate_sample_data.py` as a standard notebook.
This writes JSON files to `dbfs:/dlt-meta-demo/landing/` simulating Kafka-sourced data.

### Step 3 — Run onboarding

Run `notebooks/onboarding.py` to load the DataflowSpec JSONs into Delta config tables.
Update `CATALOG` at the top of the notebook to match your environment.

### Step 4 — Create DLT Pipelines

In Databricks UI → Workflows → Delta Live Tables → Create Pipeline:

**Bronze Pipeline:**

- Source code: `/Workspace/dlt-meta-demo/pipelines/bronze_pipeline`
- Target schema: `retail_bronze`
- Configuration: `pipeline.group = retail_bronze`

**Silver Pipeline:**

- Source code: `/Workspace/dlt-meta-demo/pipelines/silver_pipeline`
- Target schema: `retail_silver`
- Configuration: `pipeline.group = retail_silver`

Or use the settings in `pipeline_config.json` as reference.

### Step 5 — Run pipelines

Run bronze first, then silver. Check the DLT pipeline DAG — you'll see all three tables
registered dynamically from a single notebook.

---

## Key Concepts

**DataflowSpec** — The JSON specification that defines everything about a pipeline's
behavior. Source path, target schema, quality rules, SCD type. One entry per table.

**Generic Pipeline** — A single DLT notebook that reads the DataflowSpec at runtime
and registers tables dynamically. It never needs to be edited when new sources are added.

**Metaprogramming** — The pipeline generates pipeline code from configuration.
This is the core insight: behavior derived from metadata, not repeated code.

**SCD Type 1 vs Type 2** — Both handled by `dlt.apply_changes()`. The spec field
`scd_type: "1"` means overwrite (latest wins). `scd_type: "2"` means keep full history
with `__START_AT` and `__END_AT` columns managed by DLT.

---

## References

- [DLT Meta — Databricks Labs GitHub](https://github.com/databrickslabs/dlt-meta)
- [Official Docs — Databricks](https://docs.databricks.com/aws/en/ldp/developer/dlt-meta)
- [Databricks Blog — From Chaos to Scale](https://www.databricks.com/blog/chaos-scale-templatizing-spark-declarative-pipelines-dlt-meta)
- [Lakeflow Declarative Pipelines](https://www.databricks.com/product/delta-live-tables)

---

## Author

Built by [Saimanith](https://www.linkedin.com/in/saimanith-komuravelli-30203b15b) — Senior Data Engineer with experience
building large-scale retail and inventory data platforms on Databricks + Delta Lake.

_This repo is a learning implementation. Not affiliated with Databricks._
