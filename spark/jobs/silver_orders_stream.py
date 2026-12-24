from pyspark.sql import functions as F
from common.spark_session import get_spark
from common.privacy import pseudonymize

spark = get_spark("silver-orders-stream")

SILVER = "s3a://lakehouse/silver/stream_orders"
REJECTED = "s3a://lakehouse/silver/stream_orders_rejected"

SCHEMA = ("order_id string, customer_id string, product_id string, category string, "
          "quantity int, unit_price double, total double, event_ts string")

# 1) Lire Bronze en streaming
bronze = spark.readStream.format("delta").option("skipChangeCommits", "true").load("s3a://lakehouse/bronze/stream_orders")

# 2) Parser le JSON, typer la date, dédoublonner
parsed = (
    bronze.select(F.from_json("value", SCHEMA).alias("e"), "kafka_ts", "ingestion_ts")
    .select("e.*", "kafka_ts", "ingestion_ts")
    .withColumn("event_ts", F.to_timestamp("event_ts"))
    .withColumn("customer_id", pseudonymize("customer_id"))
    .dropDuplicates(["order_id"])
)

# 3) Les règles de validité
is_valid = F.coalesce(
    F.col("order_id").isNotNull()
    & (F.col("quantity") > 0)
    & (F.col("unit_price") > 0)
    & (F.abs(F.col("total") - F.col("unit_price") * F.col("quantity")) < 0.05),
    F.lit(False),
)

# La raison du rejet (testée dans cet ordre)
reject_reason = (
    F.when(F.col("order_id").isNull(), "order_id manquant")
    .when(F.coalesce(F.col("quantity") <= 0, F.lit(True)), "quantite invalide")
    .when(F.coalesce(F.col("unit_price") <= 0, F.lit(True)), "prix invalide")
    .otherwise("total incoherent")
)


# 4) Pour chaque micro-lot : trier valides / invalides
def process(batch_df, batch_id):
    batch_df.where(is_valid).write.format("delta").mode("append").save(SILVER)
    (batch_df.where(~is_valid)
        .withColumn("reject_reason", reject_reason)
        .write.format("delta").mode("append").save(REJECTED))


query = (
    parsed.writeStream.foreachBatch(process)
    .option("checkpointLocation", "s3a://lakehouse/_checkpoints/silver_stream_orders")
    .trigger(availableNow=True)   # traite tout ce qui est disponible, puis s'arrête
    .start()
)
query.awaitTermination()

# 5) Résumé
for name, path in [("valides", SILVER), ("rejetés", REJECTED)]:
    try:
        n = spark.read.format("delta").load(path).count()
    except Exception:
        n = 0   # la table n'existe pas encore si rien n'y a été écrit
    print(f"stream_orders {name} : {n}")

try:
    spark.read.format("delta").load(REJECTED).groupBy("reject_reason").count().show()
except Exception:
    pass