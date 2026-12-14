# Databricks notebook source
BASE = "/Volumes/shopstream/core/events"
SCHEMA = "event_id STRING, order_id STRING, customer_id STRING, product_id STRING, quantity INT, unit_price DECIMAL(12,2), status STRING, event_ts STRING"
stream = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", BASE + "/_schemas/bronze_orders_stream")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .schema(SCHEMA).load(BASE + "/orders_stream"))
(stream.writeStream.option("checkpointLocation", BASE + "/_checkpoints/bronze_orders_stream")
    .trigger(availableNow=True).toTable("shopstream.core.bronze_orders_stream").awaitTermination())
display(spark.sql("SELECT COUNT(*) AS events_ingested FROM shopstream.core.bronze_orders_stream"))
