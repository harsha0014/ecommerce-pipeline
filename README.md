# 🛒 E-Commerce Analytics Pipeline

An end-to-end batch data pipeline that generates simulated e-commerce events, processes them through a **Bronze → Silver → Gold Medallion Architecture** on Databricks, transforms analytics models using **dbt Core**, and visualises results in a **Streamlit dashboard** — fully orchestrated by **Apache Airflow**.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  APACHE AIRFLOW (Docker)                                        │
│                                                                 │
│  generate_events                                                │
│       │  Python: 200 orders + 40 refunds as CSV                │
│       ▼                                                         │
│  upload_to_databricks                                           │
│       │  Databricks Files API → Volumes                        │
│       ▼                                                         │
│  run_sql_transform                                              │
│       │  COPY INTO bronze → INSERT OVERWRITE silver → gold     │
│       ▼                                                         │
│  run_dbt                                                        │
│       │  dbt run: staging views + mart tables                  │
│       ▼                                                         │
│  print_summary                                                  │
└─────────────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│  DATABRICKS FREE EDITION (Serverless SQL Warehouse)             │
│                                                                 │
│  Volumes: /ecommerce/raw_data/files/orders|refunds/ (CSV)      │
│                                                                 │
│  ecommerce.bronze.orders    ← raw CSV via COPY INTO            │
│  ecommerce.bronze.refunds                                       │
│          │                                                      │
│  ecommerce.silver.orders    ← cleaned, validated, deduplicated │
│  ecommerce.silver.refunds                                       │
│          │                                                      │
│  ecommerce.gold.revenue_by_category  ← dbt mart table          │
│  ecommerce.gold.top_products         ← dbt mart table          │
│  ecommerce.gold.refund_rate          ← dbt mart table          │
└─────────────────────────────────────────────────────────────────┘
                          │
                          ▼
              Streamlit Dashboard (localhost:8501)
              KPIs · Revenue Charts · Top Products · Refund Rate
```

---

## ⚙️ Tech Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.8 (Docker, LocalExecutor) |
| Storage | Databricks Unity Catalog Volumes |
| Processing | Databricks Serverless SQL Warehouse |
| Data Format | Delta Lake (ACID, time travel) |
| Transformations | dbt Core 1.8 (dbt-databricks adapter) |
| Dashboard | Streamlit + Plotly |
| Language | Python, SQL |
| Containerisation | Docker + Docker Compose |

---

## 📂 Project Structure

```
ecommerce-pipeline/
├── airflow/
│   └── dags/
│       └── ecommerce_pipeline.py     # 5-task Airflow DAG
├── databricks/
│   └── 00_setup.py                   # One-time catalog/schema/volume setup
├── dbt_project/
│   ├── dbt_project.yml               # dbt project config
│   ├── profiles.yml.example          # Connection template (copy → profiles.yml)
│   └── models/
│       ├── staging/
│       │   ├── stg_orders.sql        # View over silver.orders
│       │   └── stg_refunds.sql       # View over silver.refunds
│       └── marts/
│           ├── revenue_by_category.sql  # Daily revenue by category
│           ├── top_products.sql         # Top products by revenue
│           └── refund_rate.sql          # Refund rate per category
├── dashboard/
│   └── app.py                        # Streamlit dashboard
├── .env.example                      # Environment variables template
├── requirements.txt
└── README.md
```

---

## 🔄 How the Pipeline Works

### Airflow DAG — `ecommerce_pipeline`

The DAG runs on a `@daily` schedule with 5 tasks in sequence:

**Task 1 — `generate_events` (PythonOperator)**
Generates 200 fake orders and 40 fake refunds directly inside the Airflow DAG using `faker` and `uuid` — no external script needed. This task runs automatically every day as part of the pipeline. Events span 6 product categories (Electronics, Clothing, Books, Home & Kitchen, Sports, Beauty) with realistic price ranges, quantities, and statuses. Files are saved locally inside the Airflow container as timestamped CSVs and the batch timestamp is passed downstream via XCom.

**Task 2 — `upload_to_databricks` (PythonOperator)**
Reads the generated CSVs and uploads them to **Databricks Unity Catalog Volumes** using the Databricks Files API (`PUT /api/2.0/fs/files`). Files land at:
```
/Volumes/ecommerce/raw_data/files/orders/orders_TIMESTAMP.csv
/Volumes/ecommerce/raw_data/files/refunds/refunds_TIMESTAMP.csv
```
Volumes are used instead of DBFS because Databricks Free Edition disables DBFS public root — Volumes are the modern Unity Catalog managed storage.

**Task 3 — `run_sql_transform` (PythonOperator)**
Connects to the Databricks Serverless SQL Warehouse via `databricks-sql-connector` and executes 7 SQL statements in sequence:

*Bronze (COPY INTO):*
- Loads all new CSV files from Volumes into `bronze.orders` and `bronze.refunds`
- `COPY INTO` is idempotent — it tracks loaded files and skips already-processed ones, preventing duplicates on re-runs

*Silver (INSERT OVERWRITE):*
- `UPPER(TRIM(category))` — standardises category casing
- `CAST(event_timestamp AS TIMESTAMP)` — converts string timestamps
- `CASE WHEN amount < 50 THEN 'small'...` — derives order size bucket
- `WHERE order_id IS NOT NULL AND amount > 0` — drops invalid rows
- `SELECT DISTINCT` — deduplicates on primary key

*Gold (INSERT OVERWRITE):*
- `revenue_by_category` — daily revenue, order count, avg order value per category (completed orders only)
- `top_products` — all-time ranking by total revenue
- `refund_rate` — LEFT JOIN of orders and refunds to compute refund % per category

**Task 4 — `run_dbt` (BashOperator)**
Runs `dbt run --profiles-dir .` inside the container, which rebuilds Gold tables using dbt SQL models with `{{ ref() }}` dependencies. Staging models materialise as views over Silver; mart models materialise as tables in Gold.

**Task 5 — `print_summary` (PythonOperator)**
Logs a completion summary with batch timestamp and table names. Uses `trigger_rule="none_failed"` so it runs even if upstream tasks were skipped.

---

## 🗃️ Data Model

### Bronze Layer
Raw ingestion — data stored exactly as received from CSV files. Includes `source_file` and `ingested_at` metadata columns for auditability.

### Silver Layer
Cleaned and validated data. Transformations applied:

| Column | Transformation |
|---|---|
| `category` | `UPPER(TRIM(...))` |
| `product_name` / `status` / `reason` | `TRIM(...)` |
| `event_timestamp` | `CAST(... AS TIMESTAMP)` |
| `order_size` | Derived: small < $50, medium < $200, large ≥ $200 |
| Duplicates | Removed via `SELECT DISTINCT` on primary key |
| Bad rows | Filtered: `order_id IS NOT NULL AND amount > 0` |

### Gold Layer (dbt)

| Table | Description | Source |
|---|---|---|
| `revenue_by_category` | Daily revenue, orders, avg value per category | `stg_orders` (completed only) |
| `top_products` | All-time product ranking by revenue | `stg_orders` (completed only) |
| `refund_rate` | Refund % and amount per category | `stg_orders` + `stg_refunds` |

### dbt Model Lineage
```
silver.orders ──► stg_orders ──► revenue_by_category
                            ──► top_products
                            ──► refund_rate
                                    ▲
silver.refunds ─► stg_refunds ──────┘
```

---

## 📊 Streamlit Dashboard

The dashboard connects to Databricks SQL Warehouse via `databricks-sql-connector` and displays:

- **4 KPI metrics** — Total Revenue, Total Orders, Avg Order Value, Total Refunds
- **Revenue by Category** — bar chart of total revenue per category
- **Top 10 Products** — horizontal bar chart ranked by revenue
- **Refund Rate by Category** — bar chart with colour scale + data table

---

## 🚀 Setup Guide

### Prerequisites
- Docker Desktop installed and running
- Python 3.8+
- Databricks Free Edition account ([sign up here](https://www.databricks.com/learn/free-edition))
- Git

### Step 1: Clone the repo
```bash
git clone https://github.com/YOUR_USERNAME/ecommerce-pipeline.git
cd ecommerce-pipeline
```

### Step 2: Set up environment variables
```bash
cp .env.example .env
```
Edit `.env` with your Databricks credentials:
```
DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
DATABRICKS_TOKEN=your_token_here
DATABRICKS_SERVER_HOSTNAME=your-workspace.cloud.databricks.com
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your_warehouse_id
```

### Step 3: Configure dbt
```bash
cp dbt_project/profiles.yml.example dbt_project/profiles.yml
```
Edit `profiles.yml` with the same Databricks credentials.

### Step 4: Set up Databricks (one time only)
Open `databricks/00_setup.py` in a Databricks notebook connected to Serverless compute and run all cells. This creates:
- `ecommerce` catalog with `bronze`, `silver`, `gold`, `raw_data` schemas
- Unity Catalog Volume at `/Volumes/ecommerce/raw_data/files/`
- Bronze and Silver Delta tables

### Step 5: Install Python dependencies
```bash
pip install -r requirements.txt
```

### Step 6: Start Airflow
Add the following to your Airflow `docker-compose.yml` environment block:
```yaml
DATABRICKS_HOST: ${DATABRICKS_HOST}
DATABRICKS_TOKEN: ${DATABRICKS_TOKEN}
DATABRICKS_SERVER_HOSTNAME: ${DATABRICKS_SERVER_HOSTNAME}
DATABRICKS_HTTP_PATH: ${DATABRICKS_HTTP_PATH}
```

Copy `airflow/dags/ecommerce_pipeline.py` to your Airflow dags folder and start Airflow:
```bash
docker compose up -d
```

### Step 7: Trigger the pipeline
Open Airflow at `http://localhost:8080`, find `ecommerce_pipeline`, toggle it ON and click Trigger.

### Step 8: Run the dashboard
```bash
cd dashboard
streamlit run app.py
```
Open `http://localhost:8501`.

---

## 🔧 Key Design Decisions

**Why Databricks Volumes instead of DBFS?**
Databricks Free Edition disables DBFS public root access. Unity Catalog Volumes are the modern recommended replacement — they support fine-grained access control and are fully integrated with Unity Catalog governance.

**Why `COPY INTO` for Bronze?**
`COPY INTO` is idempotent by design — it maintains a log of loaded files and skips duplicates automatically. This means re-triggering the pipeline never results in duplicate Bronze records.

**Why both raw SQL and dbt for Gold?**
The raw SQL in `run_sql_transform` populates Gold as part of the Airflow task. dbt then rebuilds the same Gold tables with proper model dependencies, materialisation config, and lineage tracking. In production, dbt would own Gold entirely — this project demonstrates both approaches.

**Why `INSERT OVERWRITE` for Silver and Gold?**
This is a full refresh pattern — simpler and correct for batch pipelines where the entire dataset fits in memory. For large-scale production, this would be replaced with incremental merge logic.

---




**Streamlit shows no data:**
Trigger the Airflow pipeline at least once before opening the dashboard
