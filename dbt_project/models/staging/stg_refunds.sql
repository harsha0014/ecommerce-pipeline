{{ config(schema='silver') }}
SELECT
    refund_id,
    order_id,
    user_id,
    category,
    refund_amount,
    reason,
    event_timestamp,
    ingested_at
FROM ecommerce.silver.refunds