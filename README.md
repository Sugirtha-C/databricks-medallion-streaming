
# Databricks Streaming Medallion Architecture (Bronze–Silver–Gold)

## Overview
This project demonstrates an **incremental streaming data pipeline** built on **Databricks** using a **Medallion Architecture** (Bronze → Silver → Gold).  
It uses **Azure Data Lake Storage Gen2 (ADLS)** as the data source and target, **Azure Key Vault** with **Databricks Secret Scope** for secure key access, and **Auto Loader** for incremental ingestion.

The repository contains:
1. `01_Simple_Medallion_Pipeline.ipynb` – Minimal working Bronze → Silver → Gold pipeline.  
2. `02_Advanced_Medallion_Pipeline.ipynb` – Adds schema evolution, rescued data, and windowed aggregates.  
3. `evidence/` – Screenshots and run evidence for verification.

---

## Architecture
| Layer | Description | Features |
|--------|--------------|-----------|
| **Bronze** | Incrementally ingests raw JSON files from ADLS landing folder using Auto Loader. | CloudFiles, schema inference / evolution, checkpointing |
| **Silver** | Cleans and deduplicates records. Adds **rescued_data** to capture unexpected schema fields. | Delta Lake MERGE, foreachBatch upsert |
| **Gold** | Aggregates clean Silver data using daily time windows with watermarking. | Structured Streaming, window & watermark, Delta partitioning |

---

## Data Flow
1. Upload JSON files into ADLS path:  
   `abfss://rawfiles@landingzonecapstone.dfs.core.windows.net/landing/`
2. Bronze Auto Loader incrementally ingests files →  
   `/delta/bronze/orders/`
3. Silver cleans and upserts →  
   `/delta/silver/orders/`
4. Gold performs daily aggregates →  
   `/delta/gold/orders_daily_windowed/`

---

## Secrets & Configuration
| Setting | Example |
|----------|----------|
| Storage Account | `landingzonecapstone` |
| Container | `rawfiles` |
| Secret Scope | `streamingScope` |
| Secret Key | `storage-account-key` |
| Landing Folder | `landing` |
| File Format | `json` |

Example setup:

```python
spark.conf.set(
    "fs.azure.account.key.landingzonecapstone.dfs.core.windows.net",
    dbutils.secrets.get("streamingScope", "storage-account-key")
)
````

---

## Running the Pipeline

1. Start Databricks cluster.
2. Run the setup/config cell (sets secrets & paths).
3. Start streams in order → **Bronze**, then **Silver**, then **Gold**.
4. Upload JSON files to the landing folder.
5. Trigger micro-batches manually:

```python
bronze_query.processAllAvailable()
silver_q.processAllAvailable()
gold_q.processAllAvailable()
```

---

## Expected Outputs

### **Silver**

| order_id | order_status    | rescued_data                                |
| -------- | --------------- | ------------------------------------------- |
| 12       | PENDING_PAYMENT | `{"promo":{"code":"SUMMER","discount":10}}` |
| 13       | PROCESSING      | `{"special_note":"delayed"}`                |

### **Gold**

| order_dt   | order_count | order_amount_sum |
| ---------- | ----------- | ---------------- |
| 2013-07-24 | 1           | 99.99            |
| 2013-07-25 | 4           | 145.49           |
| 2013-07-26 | 1           | 12.50            |

---

## Teardown

Stop all active streams cleanly:

```python
for q in spark.streams.active:
    q.stop()
print("All streams stopped safely.")
```

---

## Concepts Demonstrated

* Databricks Auto Loader for incremental ingestion
* Schema evolution with `cloudFiles.schemaEvolutionMode`
* Rescued data handling for new fields
* Delta Lake MERGE using `foreachBatch`
* Watermarking and time-window aggregations
* Delta partitioning for optimized reads

---

## Repository Structure

```plaintext
databricks-medallion-streaming/
│
├── notebooks/
│   ├── 01_Simple_Medallion_Pipeline.ipynb
│   └── 02_Advanced_Medallion_Pipeline.ipynb
│
├── evidence/
│   ├── screenshots/
│   │   ├── bronze_output.png
│   │   ├── silver_rescued_data.png
│   │   └── gold_windowed_output.png
│   └── pipeline_run_summary.xlsx  # optional
│
├── README.md
└── .gitignore
```

---

## Author

Created by a **QA → Data Engineering transitioner**.
Focus: clean, minimal, production-styled Databricks streaming pipeline demonstrating Auto Loader, schema evolution, and Delta Lake integration.

---

*End-to-end Medallion Architecture successfully implemented and validated on Databricks.*



