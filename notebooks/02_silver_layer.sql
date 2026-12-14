-- Databricks notebook source
SELECT status, COUNT(*) AS row_count FROM shopstream.core.bronze_orders GROUP BY status;

-- COMMAND ----------

SELECT COUNT(*) AS duplicated_line_ids FROM (SELECT order_line_id FROM shopstream.core.bronze_orders GROUP BY order_line_id HAVING COUNT(*) > 1);

-- COMMAND ----------

SELECT COUNT(*) AS invalid_quantity_rows FROM shopstream.core.bronze_orders WHERE TRY_CAST(quantity AS INT) <= 0;

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.silver_orders_valid USING DELTA AS
WITH typed AS (
 SELECT order_line_id, order_id, customer_id, product_id,
        TRY_CAST(quantity AS INT) AS quantity,
        TRY_CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
        TRY_CAST(order_ts AS TIMESTAMP) AS order_ts,
        LOWER(TRIM(status)) AS status, NULLIF(TRIM(coupon_code), '') AS coupon_code
 FROM shopstream.core.bronze_orders
), distinct_rows AS (SELECT DISTINCT * FROM typed),
ranked AS (
 SELECT *, COUNT(*) OVER (PARTITION BY order_line_id) AS versions
 FROM distinct_rows
)
SELECT order_line_id, order_id, customer_id, product_id, quantity, unit_price,
       CAST(quantity * unit_price AS DECIMAL(18,2)) AS line_revenue,
       order_ts, status, coupon_code
FROM ranked
WHERE versions = 1 AND order_line_id IS NOT NULL AND order_id IS NOT NULL
 AND customer_id IS NOT NULL AND product_id IS NOT NULL
 AND quantity > 0 AND unit_price >= 0 AND order_ts IS NOT NULL
 AND status IN ('completed', 'returned', 'cancelled');

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.silver_orders USING DELTA AS
SELECT * FROM shopstream.core.silver_orders_valid WHERE status <> 'cancelled';

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.silver_customers USING DELTA AS
SELECT DISTINCT customer_id, name, email, city, country, TRY_CAST(signup_date AS DATE) AS signup_date, signup_channel
FROM shopstream.core.bronze_customers;

-- COMMAND ----------

CREATE OR REPLACE TABLE shopstream.core.silver_products USING DELTA AS
SELECT DISTINCT product_id, product_name, category, TRY_CAST(unit_price AS DECIMAL(12,2)) AS unit_price,
 TRY_CAST(unit_cost AS DECIMAL(12,2)) AS unit_cost,
 TRY_CAST(unit_price AS DECIMAL(12,2)) - TRY_CAST(unit_cost AS DECIMAL(12,2)) AS unit_margin
FROM shopstream.core.bronze_products;

-- COMMAND ----------

-- Fail before Gold if dimensions can multiply sales or keys are missing.
SELECT assert_true(COUNT(*) = COUNT(DISTINCT customer_id), 'Duplicate or null customer keys') FROM shopstream.core.silver_customers;

-- COMMAND ----------

SELECT assert_true(COUNT(*) = COUNT(DISTINCT product_id), 'Duplicate or null product keys') FROM shopstream.core.silver_products;

-- COMMAND ----------

SELECT assert_true(COUNT(*) = 0, 'Invalid product cost') FROM shopstream.core.silver_products WHERE unit_cost IS NULL OR unit_cost < 0;

-- COMMAND ----------

SELECT assert_true(COUNT(*) = 0, 'Unmatched orders') FROM shopstream.core.silver_orders o LEFT JOIN shopstream.core.silver_customers c USING(customer_id) LEFT JOIN shopstream.core.silver_products p USING(product_id) WHERE c.customer_id IS NULL OR p.product_id IS NULL;
