SELECT
    product_name,
    category,
    COUNT(order_id)        AS total_orders,
    ROUND(SUM(amount), 2)  AS total_revenue,
    ROUND(AVG(amount), 2)  AS avg_order_value,
    SUM(quantity)          AS total_units_sold
FROM {{ ref('stg_orders') }}
WHERE status = 'completed'
GROUP BY product_name, category
ORDER BY total_revenue DESC