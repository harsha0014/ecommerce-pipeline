{{ config(schema='silver') }}
SELECT
    order_id,
    user_id,
    product_name,
    category,
    quantity,
    unit_price,
    amount,
    status,
    order_size,
    event_timestamp,
    ingested_at
FROM ecommerce.silver.orders