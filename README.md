<p align="center">
  <img src="Power%20BI%20Reports/olist_image.png" alt="Olist E-commerce Analytics Report" width="750" />
</p>

<h1 align="center">Olist E-Commerce Data Engineering</h1>

<p align="center">
  End-to-end Medallion Architecture data pipeline transforming raw Brazilian E-Commerce (Olist) CSV datasets into a DuckDB Star Schema, a Gold One Big Table (OBT), and Power BI analytical reports.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="PySpark" />
  <img src="https://img.shields.io/badge/Apache%20Parquet-50ABF1?style=for-the-badge&logo=apache&logoColor=white" alt="Apache Parquet" />
  <img src="https://img.shields.io/badge/DuckDB-FFF000?style=for-the-badge&logo=duckdb&logoColor=black" alt="DuckDB" />
  <img src="https://img.shields.io/badge/SQL-4479A1?style=for-the-badge&logo=postgresql&logoColor=white" alt="SQL" />
  <img src="https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI" />
</p>

---

## Overview

This project implements a local, reproducible **Medallion Architecture** (`Bronze -> Silver -> Warehouse / Gold`) for the **Olist Brazilian E-Commerce** dataset. Raw CSV files are ingested with **PySpark** into Parquet, cleaned and type-cast in the Silver layer, loaded into a **DuckDB** dimensional Star Schema, combined into an analytics-ready **Gold One Big Table (OBT)**, and surfaced in **Power BI** reports.

---

## Data Flow Diagram

![Olist E-commerce Data Engineering — End-to-End Data Flow](assets/data_flow_diagram.png)

### Interactive Pipeline Flow (Mermaid)

```mermaid
flowchart LR
    A["1. Raw Data<br/>9 Olist CSVs<br/>(data/raw/)"] --> B["2. Bronze Layer<br/>src/bronze/ingestion.py<br/>PySpark -> Raw Parquet"]
    B --> C["3. Silver Layer<br/>entities_transformation.py<br/>orders_transformation.py<br/>Cleaned & Typed Parquet"]
    C --> D["4a. DuckDB Warehouse<br/>src/warehouse/load_parquet_db.py<br/>Star Schema (olist.duckdb)"]
    C --> E["4b. Gold Layer (OBT)<br/>src/gold/create_obt.py<br/>obt_orders Parquet"]
    D --> E
    E --> F["5. BI & Reporting<br/>Power BI Reports<br/>(.rdl, .xlsx, .pdf)"]
    D --> F
```

---

## Tech Stack

| Layer / Role | Technology | Purpose |
| :--- | :--- | :--- |
| **Orchestration** | Python (`run_pipeline.py`) | Sequential pipeline runner with step validation and runtime logging |
| **Data Processing** | Apache PySpark | Distributed ingestion, null handling, schema enforcement, and OBT joins |
| **Storage Format** | Apache Parquet | Columnar storage across Bronze, Silver, and Gold layers |
| **Data Warehouse** | DuckDB (`olist.duckdb`) & SQL (`tables_ddl.sql`) | Embedded OLAP warehouse hosting Star Schema marts |
| **BI & Visualization** | Power BI / Report Builder | Paginated & analytical reporting (`.rdl`, `.xlsx`, `.pdf`) |

---

## Raw Datasets

The pipeline ingests **9 raw CSV files** located in `data/raw/`:

- `olist_customers_dataset.csv`
- `olist_geolocation_dataset.csv`
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`
- `product_category_name_translation.csv`

---

## Pipeline Stages

1. **Bronze Ingestion (`src/bronze/ingestion.py`)**
   - Reads the 9 raw CSV datasets with PySpark and writes raw Parquet tables to `data/processed/bronze/`.
2. **Silver Transformations (`src/silver/entities_transformation.py`, `src/silver/orders_transformation.py`)**
   - Standardizes data types, handles missing/null values, and outputs cleaned Parquet datasets to `data/processed/silver/`.
3. **Data Warehouse Load (`src/warehouse/load_parquet_db.py`, `data/warehouse/tables_ddl.sql`)**
   - Loads Silver Parquet files into `data/warehouse/olist.duckdb` across Star Schema marts:
     - `OLIST_DM_MART` (`DIM_CUSTOMERS`, `DIM_PRODUCTS`, `DIM_SELLERS`, `DIM_PRODUCT_CATEGORY`)
     - `OLIST_FT_MART` (`FACT_ORDERS`, `FACT_ORDER_ITEMS`, `FACT_PAYMENTS`, `FACT_ORDER_REVIEWS`)
     - `OLIST_GEO_MART` (`DIM_GEOLOCATION`)
     - `OLIST_PERIOD_MART` (`DIM_DATE`)
4. **Gold OBT Creation (`src/gold/create_obt.py`)**
   - Joins warehouse/silver datasets into an analytics-ready One Big Table (`obt_orders`) stored in `data/processed/gold/obt_orders/`.
5. **BI & Analytics (`Power BI Reports/`)**
   - Reporting artifacts including `Order_Details_Report.rdl`, `Order_Details_Report.xlsx`, and `Order_Details_Report.pdf`.

---

## Project Structure

```text
Olist_E-commerce_Data_Engineering/
├── assets/
│   └── data_flow_diagram.png
├── data/
│   ├── raw/                        # 9 source Olist CSV files
│   ├── processed/
│   │   ├── bronze/                 # Raw Parquet tables
│   │   ├── silver/                 # Cleaned & typed Parquet tables
│   │   └── gold/
│   │       └── obt_orders/         # Gold One Big Table (OBT) Parquet
│   └── warehouse/
│       ├── olist.duckdb            # DuckDB analytical warehouse
│       └── tables_ddl.sql          # Star Schema DDL definitions
├── Power BI Reports/
│   ├── olist_image.png
│   ├── Order_Details_Report.rdl
│   ├── Order_Details_Report.xlsx
│   └── Order_Details_Report.pdf
├── src/
│   ├── bronze/
│   │   └── ingestion.py
│   ├── silver/
│   │   ├── entities_transformation.py
│   │   └── orders_transformation.py
│   ├── warehouse/
│   │   └── load_parquet_db.py
│   └── gold/
│       └── create_obt.py
├── run_pipeline.py                 # End-to-end pipeline orchestrator
└── README.md
```

---

## How to Run

1. Activate the virtual environment:
   ```powershell
   .\.venv\Scripts\Activate.ps1
   ```
2. Run the full end-to-end pipeline:
   ```powershell
   python run_pipeline.py
   ```
