from pyspark.sql import functions as F
from common.gold import weekly_metrics, with_week
from common.spark_session import get_spark

spark = get_spark("gold-sales-weekly")
S = "s3a://lakehouse/silver/"
GOLD = "s3a://lakehouse/gold/sales_weekly_category"


def read(name):
    return spark.read.format("delta").load(S + name).drop("silver_ts")


orders, items = read("orders"), read("order_items")
products = read("products").select("product_id", "product_category_name")
ref = read("ref_category")

sales = (
    orders.where(~F.col("order_status").isin("canceled", "unavailable"))  # ventes annulées exclues
    .join(items, "order_id")
    .join(products, "product_id", "left")
    .join(ref, "product_category_name", "left")
    .withColumn("category", F.coalesce("category_en", "product_category_name", F.lit("unknown")))
)

weekly = (
    weekly_metrics(with_week(sales, "order_purchase_timestamp"),
                   units=F.lit(1), revenue=F.col("price"))   # 1 ligne d'article = 1 unité
    .withColumn("layer", F.lit("batch"))
    .withColumn("gold_ts", F.current_timestamp())
)
weekly.write.format("delta").mode("overwrite").save(GOLD)

g = spark.read.format("delta").load(GOLD)
print("lignes Gold batch :", g.count())
g.agg(F.min("week").alias("premiere_semaine"), F.max("week").alias("derniere_semaine"),
      F.countDistinct("category").alias("categories")).show()
g.groupBy("category").agg(F.round(F.sum("revenue"), 0).alias("revenue")) \
    .orderBy(F.desc("revenue")).show(5, truncate=False)