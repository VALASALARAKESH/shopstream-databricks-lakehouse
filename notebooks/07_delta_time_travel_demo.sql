-- Databricks notebook source
CREATE OR REPLACE TABLE shopstream.core.silver_orders_audit_demo USING DELTA AS SELECT * FROM shopstream.core.silver_orders_valid;

-- COMMAND ----------

DESCRIBE HISTORY shopstream.core.silver_orders_audit_demo;

-- COMMAND ----------

DELETE FROM shopstream.core.silver_orders_audit_demo WHERE status = 'cancelled';

-- COMMAND ----------

DESCRIBE HISTORY shopstream.core.silver_orders_audit_demo;

-- COMMAND ----------

-- For a NEW demo table, version 0 is before the DELETE. On reruns, use the version from DESCRIBE HISTORY instead.
SELECT COUNT(*) AS before_delete FROM shopstream.core.silver_orders_audit_demo VERSION AS OF 0;

-- COMMAND ----------

SELECT COUNT(*) AS after_delete FROM shopstream.core.silver_orders_audit_demo;
