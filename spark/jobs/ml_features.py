from pyspark.sql import Window
from pyspark.sql import functions as F
from common.spark_session import get_spark

H = 4                                       # horizon : on prédit 4 semaines à l'avance
START, END = "2017-01-02", "2018-08-20"     # période bien remplie, semaines complètes
N_CATEGORIES = 15
BLACK_FRIDAY_WEEKS = ["2016-11-21", "2017-11-20", "2018-11-19"]   # lundis des semaines Black Friday
G = "s3a://lakehouse/gold/"

spark = get_spark("ml-features")

weekly = (
    spark.read.format("delta").load(G + "sales_weekly_category")
    .where((F.col("week") >= START) & (F.col("week") <= END))
    .where(F.col("category") != "unknown")
    .select("week", "category", "units")
)

# Les catégories les plus vendues
top = (weekly.groupBy("category").agg(F.sum("units").alias("u"))
       .orderBy(F.desc("u")).limit(N_CATEGORIES).select("category"))
print("Catégories retenues :", [r.category for r in top.collect()])

# Grille complète : toutes les semaines x toutes les catégories retenues
weeks = spark.sql(
    f"SELECT explode(sequence(to_date('{START}'), to_date('{END}'), interval 7 day)) AS week")
dense = (
    weeks.crossJoin(top)
    .join(weekly, ["week", "category"], "left")
    .withColumn("units", F.coalesce("units", F.lit(0)).cast("double"))   # pas de vente = 0
)

# Variables construites à partir du passé uniquement
w = Window.partitionBy("category").orderBy("week")
feat = dense.withColumn("rn", F.row_number().over(w))
for k in range(H, H + 4):                                  # ventes il y a H, H+1, H+2, H+3 semaines
    feat = feat.withColumn(f"lag_{k}", F.lag("units", k).over(w))

feat = (
    feat
    .withColumn("mean4", F.avg("units").over(w.rowsBetween(-(H + 3), -H)))   # moyenne des 4 semaines (t-H à t-H-3)
    .withColumn("mean8", F.avg("units").over(w.rowsBetween(-(H + 7), -H)))   # moyenne sur 8 semaines
    .withColumn("trend", F.col("mean4") / (F.col("mean8") + 1))              # >1 : ça monte
    .withColumn("weekofyear", F.weekofyear("week"))
    .withColumn("month", F.month("week"))
    .withColumn("is_black_friday", F.col("week").cast("string").isin(*BLACK_FRIDAY_WEEKS).cast("int"))
    .where(F.col("rn") > H + 7)                  # on retire les premières semaines (historique insuffisant)
    .drop("rn")
)
feat.write.format("delta").mode("overwrite").save(G + "ml_features")

f = spark.read.format("delta").load(G + "ml_features")
print("lignes de features :", f.count())
f.agg(F.min("week").alias("premiere_semaine"), F.max("week").alias("derniere_semaine"),
      F.countDistinct("category").alias("categories")).show()
f.where("category = 'health_beauty'").orderBy("week").select(
    "week", "units", "lag_4", "mean4", "mean8", "is_black_friday").show(5)