-- Databricks notebook source
CREATE OR REPLACE TABLE shopstream.core.gold_daily_revenue USING DELTA AS
SELECT DATE(order_ts) AS order_date, COUNT(DISTINCT order_id) AS orders,
 SUM(quantity) AS units_sold, SUM(line_revenue) AS revenue
FROM shopstream.core.silver_orders WHERE status = 'completed' GROUP BY DATE(order_ts);

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.gold_category_performance USING DELTA AS
SELECT p.category, COUNT(DISTINCT o.order_id) AS orders, SUM(o.quantity) AS units_sold,
 SUM(o.line_revenue) AS revenue,
 SUM(o.line_revenue - o.quantity * p.unit_cost) AS gross_margin
FROM shopstream.core.silver_orders o JOIN shopstream.core.silver_products p USING(product_id)
WHERE o.status = 'completed' GROUP BY p.category;

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.gold_customer_ltv USING DELTA AS
SELECT c.customer_id, c.name, c.country, c.signup_channel,
 COUNT(DISTINCT o.order_id) AS lifetime_orders, SUM(o.line_revenue) AS lifetime_revenue
FROM shopstream.core.silver_orders o JOIN shopstream.core.silver_customers c USING(customer_id)
WHERE o.status = 'completed' GROUP BY c.customer_id, c.name, c.country, c.signup_channel;
