SELECT
    DATE(event_timestamp)                                        AS event_date,
    category,
    COUNT(order_id)                                              AS order_count,
    ROUND(SUM(amount), 2)                                        AS total_revenue,
    ROUND(AVG(amount), 2)                                        AS avg_order_value,
    ROUND(SUM(amount) / NULLIF(COUNT(order_id), 0), 2)           AS revenue_per_order
FROM {{ ref('stg_orders') }}
WHERE status = 'completed'
GROUP BY DATE(event_timestamp), category
ORDER BY event_date DESC, total_revenue DESC