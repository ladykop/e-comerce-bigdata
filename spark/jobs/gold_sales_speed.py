from pyspark.sql import functions as F
from common.gold import weekly_metrics, with_week
from common.spark_session import get_spark

spark = get_spark("gold-sales-speed")
GOLD = "s3a://lakehouse/gold/sales_weekly_category_speed"

stream = spark.read.format("delta").load("s3a://lakehouse/silver/stream_orders")

speed = (
    weekly_metrics(with_week(stream, "event_ts"),
                   units=F.col("quantity"), revenue=F.col("total"))   # MÊME fonction que le batch
    .withColumn("layer", F.lit("speed"))
    .withColumn("gold_ts", F.current_timestamp())
)
speed.write.format("delta").mode("overwrite").save(GOLD)

g = spark.read.format("delta").load(GOLD)
print("lignes Gold speed :", g.count())
g.agg(F.min("week").alias("premiere_semaine"), F.max("week").alias("derniere_semaine"),
      F.sum("units").alias("unites"), F.round(F.sum("revenue"), 2).alias("revenue")).show()