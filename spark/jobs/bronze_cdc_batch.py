from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("bronze-cdc-batch")
TABLES = ["orders", "order_items", "order_payments", "customers", "products", "sellers"]

for t in TABLES:
    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", f"shop.public.{t}")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    bronze = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),   # le JSON Debezium, tel quel
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
        F.lit("postgres_cdc").alias("source"),
    )

    path = f"s3a://lakehouse/bronze/cdc_{t}"
    bronze.write.format("delta").mode("overwrite").save(path)
    print(f"{t}: {spark.read.format('delta').load(path).count()} messages en Bronze")