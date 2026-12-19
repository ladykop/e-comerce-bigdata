from datetime import timedelta

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F
from common.spark_session import get_spark

H, TEST_WEEKS = 4, 8
G = "s3a://lakehouse/gold/"

spark = get_spark("ml-train")
df = spark.read.format("delta").load(G + "ml_features")

# Séparation dans le temps : les 8 dernières semaines servent de test
last = df.agg(F.max("week")).first()[0]
cutoff = last - timedelta(weeks=TEST_WEEKS - 1)
train, test = df.where(F.col("week") < cutoff), df.where(F.col("week") >= cutoff)
print(f"entrainement : {train.count()} lignes (avant {cutoff}) | test : {test.count()} lignes (depuis {cutoff})")

feature_cols = [f"lag_{k}" for k in range(H, H + 4)] + [
    "mean4", "mean8", "trend", "weekofyear", "month", "is_black_friday", "category_idx"]

pipeline = Pipeline(stages=[
    StringIndexer(inputCol="category", outputCol="category_idx", handleInvalid="keep"),
    VectorAssembler(inputCols=feature_cols, outputCol="features"),
    GBTRegressor(featuresCol="features", labelCol="units",
                 maxIter=60, maxDepth=4, stepSize=0.1, seed=42),
])
model = pipeline.fit(train)

pred = (
    model.transform(test)
    .withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))   # pas de ventes négatives
    .withColumn("pred_naive", F.col(f"lag_{H}"))      # baseline 1 : "comme il y a 4 semaines"
    .withColumn("pred_mean4", F.col("mean4"))         # baseline 2 : moyenne mobile
)


def score(name, col):
    rmse = RegressionEvaluator(labelCol="units", predictionCol=col, metricName="rmse").evaluate(pred)
    mae = RegressionEvaluator(labelCol="units", predictionCol=col, metricName="mae").evaluate(pred)
    wape = pred.agg(F.sum(F.abs(F.col("units") - F.col(col))) / F.sum("units")).first()[0]
    print(f"{name:<30} RMSE={rmse:7.2f}  MAE={mae:7.2f}  WAPE={100 * wape:5.1f} %")


print("\n=== Résultats sur les 8 dernières semaines (horizon : 4 semaines) ===")
score("Baseline : comme il y a 4 sem.", "pred_naive")
score("Baseline : moyenne mobile", "pred_mean4")
score("GBTRegressor (MLlib)", "prediction")

print("\n=== Variables les plus utiles ===")
importances = model.stages[-1].featureImportances.toArray()
for name, value in sorted(zip(feature_cols, importances), key=lambda x: -x[1])[:6]:
    print(f"  {name:<18} {value:.3f}")

pred.where("category = 'health_beauty'").orderBy("week").select(
    "week", "units", F.round("prediction", 1).alias("prevu")).show()

pred.select("week", "category", "units", "prediction", "pred_naive", "pred_mean4") \
    .write.format("delta").mode("overwrite").save(G + "demand_forecast")
model.write().overwrite().save("s3a://lakehouse/models/gbt_demand")
print("Prévisions : gold/demand_forecast | modèle : models/gbt_demand")
