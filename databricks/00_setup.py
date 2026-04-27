# 00_setup.py — Run once to initialise the project

# COMMAND ----------
# Create catalog and schemas
spark.sql("CREATE CATALOG IF NOT EXISTS ecommerce")
spark.sql("USE CATALOG ecommerce")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
spark.sql("CREATE SCHEMA IF NOT EXISTS raw_data")
print("Schemas created")

# COMMAND ----------
# %sql
# Create Volume for raw file ingestion
# CREATE VOLUME IF NOT EXISTS ecommerce.raw_data.files;

# COMMAND ----------
import os
os.makedirs("/Volumes/ecommerce/raw_data/files/orders",  exist_ok=True)
os.makedirs("/Volumes/ecommerce/raw_data/files/refunds", exist_ok=True)
print("Volume folders created")

# COMMAND ----------
# %sql
# Bronze tables
# CREATE TABLE IF NOT EXISTS ecommerce.bronze.orders (
#     order_id STRING, user_id STRING, product_name STRING,
#     category STRING, quantity INT, unit_price DOUBLE,
#     amount DOUBLE, status STRING, event_timestamp TIMESTAMP,
#     ingested_at TIMESTAMP, source_file STRING
# );
# CREATE TABLE IF NOT EXISTS ecommerce.bronze.refunds (
#     refund_id STRING, order_id STRING, user_id STRING,
#     category STRING, refund_amount DOUBLE, reason STRING,
#     event_timestamp TIMESTAMP, ingested_at TIMESTAMP, source_file STRING
# );

# COMMAND ----------
# %sql
# Silver tables
# CREATE TABLE IF NOT EXISTS ecommerce.silver.orders (
#     order_id STRING, user_id STRING, product_name STRING,
#     category STRING, quantity INT, unit_price DOUBLE,
#     amount DOUBLE, status STRING, order_size STRING,
#     event_timestamp TIMESTAMP, ingested_at TIMESTAMP
# );
# CREATE TABLE IF NOT EXISTS ecommerce.silver.refunds (
#     refund_id STRING, order_id STRING, user_id STRING,
#     category STRING, refund_amount DOUBLE, reason STRING,
#     event_timestamp TIMESTAMP, ingested_at TIMESTAMP
# );