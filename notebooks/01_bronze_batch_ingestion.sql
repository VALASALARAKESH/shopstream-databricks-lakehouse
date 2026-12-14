-- Databricks notebook source
CREATE TABLE IF NOT EXISTS shopstream.core.bronze_orders (order_line_id STRING, order_id STRING, customer_id STRING, product_id STRING, quantity STRING, unit_price STRING, order_ts STRING, status STRING, coupon_code STRING) USING DELTA;

-- COMMAND ----------

COPY INTO shopstream.core.bronze_orders
FROM '/Volumes/shopstream/core/raw/orders_2026_h1.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'mode' = 'FAILFAST');

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS shopstream.core.bronze_customers (customer_id STRING, name STRING, email STRING, city STRING, country STRING, signup_date STRING, signup_channel STRING) USING DELTA;

-- COMMAND ----------

COPY INTO shopstream.core.bronze_customers
FROM '/Volumes/shopstream/core/raw/customers.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'mode' = 'FAILFAST');

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS shopstream.core.bronze_products (product_id STRING, product_name STRING, category STRING, unit_price STRING, unit_cost STRING) USING DELTA;

-- COMMAND ----------

COPY INTO shopstream.core.bronze_products
FROM '/Volumes/shopstream/core/raw/products.csv'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'mode' = 'FAILFAST');

-- COMMAND ----------

SELECT 'orders' AS dataset, COUNT(*) AS row_count FROM shopstream.core.bronze_orders UNION ALL
SELECT 'customers' AS dataset, COUNT(*) AS row_count FROM shopstream.core.bronze_customers UNION ALL
SELECT 'products' AS dataset, COUNT(*) AS row_count FROM shopstream.core.bronze_products;
