<div align="center">
  <h1>🏅 Medallion Data Pipeline using PySpark & Delta Lake</h1>
  <p><strong>A production-ready, highly-optimized ETL pipeline built on the Medallion Architecture.</strong></p>

  ![PySpark](https://img.shields.io/badge/PySpark-3.4.1-E35A16?style=for-the-badge&logo=apachespark&logoColor=white)
  ![Delta Lake](https://img.shields.io/badge/Delta_Lake-2.4.0-00B4D8?style=for-the-badge&logo=databricks&logoColor=white)
  ![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
</div>

<br>

## 📖 Overview

This repository demonstrates a robust, end-to-end data pipeline built for scale. It ingests messy e-commerce transaction data, cleanses it, runs rigorous data quality checks, and serves analytics-ready tables for both Business Intelligence (BI) and Machine Learning (ML).

It natively uses **Delta Lake** to guarantee ACID transactions and time-travel capabilities.

---

## 🏗️ Architecture

The project follows Databricks' **Medallion Architecture**, progressing data through three distinct layers:

```mermaid
graph LR
    A[Mock Source CSV] -->|Ingest| B[(🥉 Bronze)]
    B -->|Cleanse & Validate| C[(🥈 Silver)]
    B -->|Fail Validation| Q[(🚨 Quarantine)]
    C -->|Aggregate| D[(🥇 Gold: BI Dashboards)]
    C -->|Feature Engineering| E[(🥇 Gold: ML Features)]

    classDef bronze fill:#cd7f32,stroke:#333,stroke-width:2px;
    classDef silver fill:#c0c0c0,stroke:#333,stroke-width:2px;
    classDef gold fill:#ffd700,stroke:#333,stroke-width:2px;
    classDef error fill:#ff4d4d,stroke:#333,stroke-width:2px;
    
    class B bronze;
    class C silver;
    class D,E gold;
    class Q error;
```

### 🗂️ Layer Breakdown
- **🥉 Bronze (`ingestion.py`)**: Raw data ingestion. Data is stored as-is with an added `ingestion_timestamp` for lineage tracking.
- **🥈 Silver (`transformation.py`)**: Data cleansing layer. Normalizes columns, removes duplicates, and strictly enforces types. Records failing validation are moved to a **Quarantine table**.
- **🥇 Gold (`transformation.py`)**: Business-level aggregations (e.g., Daily Revenue) and Machine Learning Feature tables (e.g., User Lifetime Value).

---

## 🛡️ Data Quality Framework

Robust data validation is handled by `validation.py`, utilizing OOP principles to provide reusable checks:
- ✅ **Null percentage thresholds**
- ✅ **Range and bounds validation**
- ✅ **Type mismatch detection**
- ✅ **Duplicate grouping identification**
- ✅ **String length & Regex pattern matching**

---

## 🚀 Key Spark Optimizations

This pipeline isn't just functional; it's designed to process big data efficiently. It leverages advanced Spark concepts:

1. **Partition Pruning**: Silver data is physically partitioned on disk by `transaction_date`, exponentially speeding up downstream date-based queries.
2. **Predicate Pushdown**: Filters (e.g., `status == 'COMPLETED'`) are executed directly at the storage level (Parquet) to prevent loading unnecessary data into memory.
3. **Broadcast Joins**: Small dimension tables (e.g., `User Demographics`) are broadcasted to all worker nodes to avoid highly expensive network shuffles.
4. **DAG Caching**: Intermediate DataFrames used by multiple downstream Gold tables are heavily cached (`df.cache()`) to prevent repetitive cluster computation.

---

## 🛠️ Quickstart Guide

### 1. Install Dependencies
Make sure you have Java and Python installed. Then, set up your environment:
```bash
pip install -r requirements.txt
```

### 2. Run the Pipeline
Execute the main orchestrator script:
```bash
python pipeline.py
```
*Note: Delta tables will be generated and saved in your local `/tmp/datalake/` directory.*

---
<div align="center">
  <i>Built with ❤️ using PySpark</i>
</div>
