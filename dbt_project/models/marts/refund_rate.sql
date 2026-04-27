WITH order_counts AS (
    SELECT category, COUNT(order_id) AS total_orders
    FROM {{ ref('stg_orders') }}
    GROUP BY category
),
refund_counts AS (
    SELECT
        category,
        COUNT(refund_id)             AS total_refunds,
        ROUND(SUM(refund_amount), 2) AS total_refund_amount
    FROM {{ ref('stg_refunds') }}
    GROUP BY category
)
SELECT
    o.category,
    o.total_orders,
    COALESCE(r.total_refunds, 0)       AS total_refunds,
    COALESCE(r.total_refund_amount, 0) AS total_refund_amount,
    ROUND(
        COALESCE(r.total_refunds, 0) * 100.0 / NULLIF(o.total_orders, 0),
    2)                                  AS refund_rate_pct
FROM order_counts o
LEFT JOIN refund_counts r ON o.category = r.category
ORDER BY refund_rate_pct DESC