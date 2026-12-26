SELECT customer_region, COUNT(*) AS order_count, SUM(amount_usd) AS total_amount
FROM {full_table}{snapshot_clause}
WHERE customer_region = 'us-east'
GROUP BY customer_region;

SELECT date_trunc('day', order_ts) AS order_day, COUNT(*) AS order_count
FROM {full_table}{snapshot_clause}
WHERE order_ts >= TIMESTAMP '{range_start}' AND order_ts < TIMESTAMP '{range_end}'
GROUP BY order_day
ORDER BY order_day;

SELECT COUNT(*) AS total_orders, SUM(amount_usd) AS total_revenue, AVG(amount_usd) AS avg_order_value
FROM {full_table}{snapshot_clause};

SELECT status, COUNT(*) AS order_count
FROM {full_table}{snapshot_clause}
WHERE status = 'CANCELLED'
GROUP BY status;
