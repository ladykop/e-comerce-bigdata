from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("bronze-orders-once")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "shop.stream.orders")
    .option("startingOffsets", "earliest")
    .load()
)

bronze = raw.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    "topic", "partition", "offset",
    F.col("timestamp").alias("kafka_ts"),
    F.current_timestamp().alias("ingestion_ts"),
    F.lit("generator").alias("source"),
)

query = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://lakehouse/_checkpoints/bronze_stream_orders")
    .trigger(availableNow=True)
    .start("s3a://lakehouse/bronze/stream_orders")
)
query.awaitTermination()
print("bronze stream_orders : lot traite")