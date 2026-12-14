-- Databricks notebook source
CREATE OR REPLACE TABLE shopstream.core.silver_orders_stream USING DELTA AS
WITH typed AS (
 SELECT DISTINCT event_id, order_id, customer_id, product_id, quantity, unit_price,
  TRY_CAST(event_ts AS TIMESTAMP) AS order_ts, LOWER(TRIM(status)) AS status
 FROM shopstream.core.bronze_orders_stream WHERE _rescued_data IS NULL
), ranked AS (SELECT *, COUNT(*) OVER(PARTITION BY event_id) AS versions FROM typed)
SELECT event_id AS order_line_id, order_id, customer_id, product_id, quantity, unit_price,
 CAST(quantity * unit_price AS DECIMAL(18,2)) AS line_revenue, order_ts, status, CAST(NULL AS STRING) AS coupon_code
FROM ranked WHERE versions = 1 AND event_id IS NOT NULL AND order_id IS NOT NULL
 AND customer_id IS NOT NULL AND product_id IS NOT NULL AND quantity > 0 AND unit_price >= 0
 AND order_ts IS NOT NULL AND status IN ('completed','returned');

-- COMMAND ----------

SELECT assert_true(COUNT(*) = 0, 'Unmatched streaming dimensions') FROM shopstream.core.silver_orders_stream o LEFT JOIN shopstream.core.silver_customers c USING(customer_id) LEFT JOIN shopstream.core.silver_products p USING(product_id) WHERE c.customer_id IS NULL OR p.product_id IS NULL;

-- COMMAND ----------

CREATE OR REPLACE VIEW shopstream.core.silver_orders_combined AS
SELECT * FROM shopstream.core.silver_orders
UNION ALL
SELECT * FROM shopstream.core.silver_orders_stream;

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.gold_combined_daily_revenue USING DELTA AS
SELECT DATE(order_ts) AS order_date, COUNT(DISTINCT order_id) AS orders,
 SUM(quantity) AS units_sold, SUM(line_revenue) AS revenue
FROM shopstream.core.silver_orders_combined WHERE status = 'completed' GROUP BY DATE(order_ts);

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.gold_combined_category_performance USING DELTA AS
SELECT p.category, COUNT(DISTINCT o.order_id) AS orders, SUM(o.quantity) AS units_sold,
 SUM(o.line_revenue) AS revenue,
 SUM(o.line_revenue - o.quantity * p.unit_cost) AS gross_margin
FROM shopstream.core.silver_orders_combined o JOIN shopstream.core.silver_products p USING(product_id)
WHERE o.status = 'completed' GROUP BY p.category;

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.gold_combined_customer_ltv USING DELTA AS
SELECT c.customer_id, c.name, c.country, c.signup_channel,
 COUNT(DISTINCT o.order_id) AS lifetime_orders, SUM(o.line_revenue) AS lifetime_revenue
FROM shopstream.core.silver_orders_combined o JOIN shopstream.core.silver_customers c USING(customer_id)
WHERE o.status = 'completed' GROUP BY c.customer_id, c.name, c.country, c.signup_channel;
