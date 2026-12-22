from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("monitor-stream")
URL = "jdbc:postgresql://postgres:5432/restitution"

SCHEMA = ("order_id string, customer_id string, product_id string, category string, "
          "quantity int, unit_price double, total double, event_ts string")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "shop.stream.orders")
    .option("startingOffsets", "latest")        # on ne surveille que le flux qui arrive maintenant
    .load()
)

events = (
    raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
    .select("e.*")
    .withColumn("event_ts", F.to_timestamp("event_ts"))
)

# Mêmes règles que silver_orders_stream.py (copiées ici : voir les limites)
status = (
    F.when(F.col("order_id").isNull(), "order_id manquant")
    .when(F.coalesce(F.col("quantity") <= 0, F.lit(True)), "quantite invalide")
    .when(F.coalesce(F.col("unit_price") <= 0, F.lit(True)), "prix invalide")
    .when(F.coalesce(F.abs(F.col("total") - F.col("unit_price") * F.col("quantity")) >= 0.05,
                     F.lit(True)), "total incoherent")
    .otherwise("valide")
)

per_minute = (
    events.withColumn("status", status)
    .groupBy(F.window("event_ts", "1 minute").alias("w"), "status")
    .agg(F.count("*").alias("events"),
         F.round(F.sum("total"), 2).alias("revenue"))
    .select(F.col("w.start").alias("minute"), "status", "events", "revenue")
)


def write(batch_df, batch_id):
    (batch_df.write.format("jdbc")
        .option("url", URL).option("dbtable", "rt_orders_minute")
        .option("user", "shop").option("password", "shop")
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")             # on vide puis on réécrit : la table est petite
        .mode("overwrite").save())


query = (
    per_minute.writeStream.outputMode("complete")
    .foreachBatch(write)
    .trigger(processingTime="5 seconds")
    .start()
)
query.awaitTermination()