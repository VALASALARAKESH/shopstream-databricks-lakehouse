# Add this file to a Lakeflow Spark Declarative Pipelines ETL pipeline.
# Default catalog: shopstream; schema: core. Independent alternative to notebook 05.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="pipe_events_bronze", comment="Raw JSON order events")
def pipe_events_bronze():
    return (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .schema("event_id STRING, order_id STRING, customer_id STRING, product_id STRING, quantity INT, unit_price DECIMAL(12,2), status STRING, event_ts STRING")
        .load("/Volumes/shopstream/core/events/orders_stream"))

@dp.materialized_view(name="pipe_events_silver")
def pipe_events_silver():
    raw = (spark.read.table("pipe_events_bronze").where("_rescued_data IS NULL")
        .select("event_id", "order_id", "customer_id", "product_id", "quantity", "unit_price",
                F.expr("try_cast(event_ts as timestamp)").alias("event_ts"), F.lower(F.trim("status")).alias("status"))
        .distinct())
    good_ids = raw.groupBy("event_id").count().where("count = 1").select("event_id")
    return (raw.join(good_ids, "event_id").where("order_id IS NOT NULL AND customer_id IS NOT NULL AND product_id IS NOT NULL AND quantity > 0 AND unit_price >= 0 AND event_ts IS NOT NULL AND status IN ('completed','returned')"))

@dp.materialized_view(name="pipe_daily_revenue")
def pipe_daily_revenue():
    return (spark.read.table("pipe_events_silver").where("status = 'completed'")
        .groupBy(F.to_date("event_ts").alias("event_date"))
        .agg(F.count("*").alias("events"), F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue")))
