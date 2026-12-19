from pyspark.sql import Window
from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("gold-serving")
G = "s3a://lakehouse/gold/"
COLS = ["week", "category", "units", "orders", "revenue", "avg_price", "layer"]

batch = spark.read.format("delta").load(G + "sales_weekly_category").select(*COLS)
speed = spark.read.format("delta").load(G + "sales_weekly_category_speed").select(*COLS)

# Règle de réconciliation : pour une même (semaine, catégorie), le batch fait foi
# (il est recalculé en entier à partir de l'historique), le speed ne comble que ce qui manque.
priority = F.when(F.col("layer") == "batch", 1).otherwise(2)
w = Window.partitionBy("week", "category").orderBy(priority)

serving = (
    batch.unionByName(speed)
    .withColumn("rn", F.row_number().over(w))
    .where("rn = 1").drop("rn")
    .withColumn("gold_ts", F.current_timestamp())
)
serving.write.format("delta").mode("overwrite").save(G + "sales_serving")

s = spark.read.format("delta").load(G + "sales_serving")
print("lignes vue de service :", s.count())
s.groupBy("layer").agg(
    F.count("*").alias("lignes"), F.min("week").alias("de"), F.max("week").alias("a"),
    F.round(F.sum("revenue"), 0).alias("revenue"),
).show()