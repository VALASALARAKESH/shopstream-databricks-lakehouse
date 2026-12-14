-- Databricks notebook source
CREATE CATALOG IF NOT EXISTS shopstream;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS shopstream.core;

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS shopstream.core.raw;

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS shopstream.core.events;
