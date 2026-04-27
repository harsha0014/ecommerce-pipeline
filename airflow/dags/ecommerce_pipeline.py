from __future__ import annotations

import base64
import os
import csv
import uuid
import random
import time
import requests
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from databricks import sql as dbsql


# ── Config — paste your notebook paths here ───────────────────────────────────
DATABRICKS_HOST    = os.environ["DATABRICKS_HOST"]
DATABRICKS_TOKEN   = os.environ["DATABRICKS_TOKEN"]
DATABRICKS_CLUSTER = os.environ["DATABRICKS_CLUSTER_ID"]

BRONZE_NOTEBOOK = "/Workspace/Shared/ecom/bronze_ingest"    
SILVER_NOTEBOOK = "/Workspace/Shared/ecom/silver_transform"  
GOLD_NOTEBOOK   = "/Workspace/Shared/ecom/gold_aggregate"    

RAW_DATA_DIR = "/opt/airflow/ecommerce_raw"

HEADERS = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type":  "application/json",
}

CATEGORIES = ["Electronics", "Clothing", "Books", "Home & Kitchen", "Sports", "Beauty"]
PRODUCTS = {
    "Electronics":   ["Laptop", "Headphones", "Smartphone", "Tablet"],
    "Clothing":      ["T-Shirt", "Jeans", "Jacket", "Sneakers"],
    "Books":         ["Fiction Novel", "Data Engineering Book", "Cook Book"],
    "Home & Kitchen":["Blender", "Coffee Maker", "Air Fryer"],
    "Sports":        ["Yoga Mat", "Dumbbells", "Running Shoes"],
    "Beauty":        ["Face Cream", "Shampoo", "Lipstick"],
}


# ── Task Functions ────────────────────────────────────────────────────────────

def generate_events(**context):
    os.makedirs(RAW_DATA_DIR, exist_ok=True)
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    # Orders
    orders = []
    for _ in range(200):
        cat   = random.choice(CATEGORIES)
        prod  = random.choice(PRODUCTS[cat])
        qty   = random.randint(1, 5)
        price = round(random.uniform(5.0, 500.0), 2)
        orders.append({
            "order_id":        str(uuid.uuid4()),
            "user_id":         str(uuid.uuid4()),
            "product_name":    prod,
            "category":        cat,
            "quantity":        qty,
            "unit_price":      price,
            "amount":          round(qty * price, 2),
            "status":          random.choice(["completed", "pending", "cancelled"]),
            "event_timestamp": datetime.utcnow().isoformat(),
        })

    orders_path = os.path.join(RAW_DATA_DIR, f"orders_{ts}.csv")
    with open(orders_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=orders[0].keys())
        w.writeheader(); w.writerows(orders)

    # Refunds
    refunds = []
    for _ in range(40):
        cat = random.choice(CATEGORIES)
        refunds.append({
            "refund_id":       str(uuid.uuid4()),
            "order_id":        str(uuid.uuid4()),
            "user_id":         str(uuid.uuid4()),
            "category":        cat,
            "refund_amount":   round(random.uniform(5.0, 500.0), 2),
            "reason":          random.choice(["damaged", "wrong_item", "not_needed", "late_delivery"]),
            "event_timestamp": datetime.utcnow().isoformat(),
        })

    refunds_path = os.path.join(RAW_DATA_DIR, f"refunds_{ts}.csv")
    with open(refunds_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=refunds[0].keys())
        w.writeheader(); w.writerows(refunds)

    print(f"Generated {len(orders)} orders and {len(refunds)} refunds — timestamp: {ts}")
    context["ti"].xcom_push(key="batch_ts", value=ts)


def upload_to_databricks(**context):
    ts = context["ti"].xcom_pull(key="batch_ts", task_ids="generate_events")

    def upload_file(local_path, volume_path):
        with open(local_path, "rb") as f:
            file_content = f.read()

        resp = requests.put(
            f"{DATABRICKS_HOST}/api/2.0/fs/files{volume_path}",
            headers={
                "Authorization": f"Bearer {DATABRICKS_TOKEN}",
            },
            data=file_content,
        )
        if resp.status_code not in (200, 204):
            raise Exception(f"Volume upload failed for {volume_path}: {resp.text}")
        print(f"Uploaded to {volume_path}")

    upload_file(
        os.path.join(RAW_DATA_DIR, f"orders_{ts}.csv"),
        f"/Volumes/ecommerce/raw_data/files/orders/orders_{ts}.csv",
    )
    upload_file(
        os.path.join(RAW_DATA_DIR, f"refunds_{ts}.csv"),
        f"/Volumes/ecommerce/raw_data/files/refunds/refunds_{ts}.csv",
    )
    print("Upload complete")


def run_sql_transform(**context):
    """Run Bronze→Silver→Gold SQL transforms directly via Databricks SQL connector."""


    conn = dbsql.connect(
    server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
    http_path=os.environ["DATABRICKS_HTTP_PATH"],
    access_token=os.environ["DATABRICKS_TOKEN"],
)

    ts = context["ti"].xcom_pull(key="batch_ts", task_ids="generate_events")

    statements = [
        # ── BRONZE ORDERS ─────────────────────────────────────────────
        """
        COPY INTO ecommerce.bronze.orders
        FROM (
            SELECT
                order_id,
                user_id,
                product_name,
                category,
                CAST(quantity AS INT)       AS quantity,
                CAST(unit_price AS DOUBLE)  AS unit_price,
                CAST(amount AS DOUBLE)      AS amount,
                status,
                event_timestamp,
                current_timestamp()         AS ingested_at,
                _metadata.file_path         AS source_file
            FROM '/Volumes/ecommerce/raw_data/files/orders/'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
        """,

        # ── BRONZE REFUNDS ────────────────────────────────────────────
        """
        COPY INTO ecommerce.bronze.refunds
        FROM (
            SELECT
                refund_id,
                order_id,
                user_id,
                category,
                CAST(refund_amount AS DOUBLE) AS refund_amount,
                reason,
                event_timestamp,
                current_timestamp()           AS ingested_at,
                _metadata.file_path           AS source_file
            FROM '/Volumes/ecommerce/raw_data/files/refunds/'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
        """,

        # ── SILVER ──────────────────────────────────────────────────────
        """
        INSERT OVERWRITE ecommerce.silver.orders
        SELECT DISTINCT
            order_id,
            user_id,
            TRIM(product_name)    AS product_name,
            UPPER(TRIM(category)) AS category,
            quantity,
            unit_price,
            amount,
            TRIM(status)          AS status,
            CASE
                WHEN amount < 50  THEN 'small'
                WHEN amount < 200 THEN 'medium'
                ELSE 'large'
            END                   AS order_size,
            CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
            ingested_at
        FROM ecommerce.bronze.orders
        WHERE order_id IS NOT NULL
          AND amount IS NOT NULL
          AND amount > 0
        """,
        """
        INSERT OVERWRITE ecommerce.silver.refunds
        SELECT DISTINCT
            refund_id,
            order_id,
            user_id,
            UPPER(TRIM(category)) AS category,
            refund_amount,
            TRIM(reason)          AS reason,
            CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
            ingested_at
        FROM ecommerce.bronze.refunds
        WHERE refund_id IS NOT NULL
          AND refund_amount IS NOT NULL
          AND refund_amount > 0
        """,
        

        # ── GOLD ────────────────────────────────────────────────────────
        """
        INSERT OVERWRITE ecommerce.gold.revenue_by_category
        SELECT
            DATE(event_timestamp)                              AS event_date,
            category,
            COUNT(order_id)                                    AS order_count,
            ROUND(SUM(amount), 2)                              AS total_revenue,
            ROUND(AVG(amount), 2)                              AS avg_order_value,
            ROUND(SUM(amount) / NULLIF(COUNT(order_id), 0), 2) AS revenue_per_order
        FROM ecommerce.silver.orders
        WHERE status = 'completed'
        GROUP BY DATE(event_timestamp), category
        """,
        """
        INSERT OVERWRITE ecommerce.gold.top_products
        SELECT
            product_name,
            category,
            COUNT(order_id)       AS total_orders,
            ROUND(SUM(amount), 2) AS total_revenue,
            ROUND(AVG(amount), 2) AS avg_order_value,
            SUM(quantity)         AS total_units_sold
        FROM ecommerce.silver.orders
        WHERE status = 'completed'
        GROUP BY product_name, category
        ORDER BY total_revenue DESC
        """,
        """
        INSERT OVERWRITE ecommerce.gold.refund_rate
        WITH order_counts AS (
            SELECT category, COUNT(order_id) AS total_orders
            FROM ecommerce.silver.orders
            GROUP BY category
        ),
        refund_counts AS (
            SELECT category,
                COUNT(refund_id)             AS total_refunds,
                ROUND(SUM(refund_amount), 2) AS total_refund_amount
            FROM ecommerce.silver.refunds
            GROUP BY category
        )
        SELECT
            o.category,
            o.total_orders,
            COALESCE(r.total_refunds, 0)       AS total_refunds,
            COALESCE(r.total_refund_amount, 0) AS total_refund_amount,
            ROUND(COALESCE(r.total_refunds, 0) * 100.0 / NULLIF(o.total_orders, 0), 2) AS refund_rate_pct
        FROM order_counts o
        LEFT JOIN refund_counts r ON o.category = r.category
        ORDER BY refund_rate_pct DESC
        """,
    ]

    with conn.cursor() as cursor:
        for i, stmt in enumerate(statements, 1):
            print(f"Running statement {i}/{len(statements)}...")
            cursor.execute(stmt)
            print(f"Statement {i} complete")

    conn.close()
    print("All Bronze → Silver → Gold transforms complete")


def print_summary(**context):
    ts = context["ti"].xcom_pull(key="batch_ts", task_ids="generate_events")
    print("=" * 60)
    print("ECOMMERCE PIPELINE COMPLETE")
    print(f"Batch:   {ts}")
    print(f"Bronze:  ecommerce.bronze.orders / refunds")
    print(f"Silver:  ecommerce.silver.orders / refunds")
    print(f"Gold:    ecommerce.gold.revenue_by_category")
    print(f"         ecommerce.gold.top_products")
    print(f"         ecommerce.gold.refund_rate")
    print("=" * 60)


# ── DAG ───────────────────────────────────────────────────────────────────────

default_args = {
    "owner":            "harsha",
    "retries":          1,
    "retry_delay":      timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="ecommerce_pipeline",
    default_args=default_args,
    description="E-Commerce: generate → DBFS → Databricks Bronze/Silver/Gold → dbt",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ecommerce", "databricks", "dbt"],
) as dag:

    t1 = PythonOperator(task_id="generate_events",       python_callable=generate_events)
    t2 = PythonOperator(task_id="upload_to_databricks",  python_callable=upload_to_databricks)
    t3 = PythonOperator(
    task_id="run_sql_transform",
    python_callable=run_sql_transform,)
    t6 = BashOperator(  task_id="run_dbt",
                        bash_command="cd /opt/airflow/dbt_project && dbt run --profiles-dir .")
    t7 = PythonOperator(task_id="print_summary",         python_callable=print_summary,
                        trigger_rule="none_failed")

    t1 >> t2 >> t3 >> t6 >> t7