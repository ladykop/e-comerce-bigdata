import os
os.environ["GIT_PYTHON_REFRESH"] = "quiet"        # coupe l'avertissement Git de MLflow

from datetime import timedelta

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F
from common.spark_session import get_spark

H, VAL_WEEKS, TEST_WEEKS = 4, 8, 8
G = "s3a://lakehouse/gold/"

LAGS = [f"lag_{k}" for k in range(H, H + 4)]
BASE = LAGS + ["mean4", "mean8", "trend", "is_black_friday", "category_idx"]
CALENDAR = ["weekofyear", "month"]

VARIANTS = {
    "A_toutes_variables":    dict(features=BASE + CALENDAR, log=False, depth=4, iters=60, step=0.1, min_inst=1),
    "B_sans_calendrier":     dict(features=BASE,            log=False, depth=4, iters=60, step=0.1, min_inst=1),
    "C_log_sans_calendrier": dict(features=BASE,            log=True,  depth=4, iters=60, step=0.1, min_inst=1),
    "D_prudent":             dict(features=BASE,            log=False, depth=3, iters=40, step=0.1, min_inst=10),
}

spark = get_spark("ml-experiments")
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("demand-forecast-4w")

# ---------- Les trois périodes ----------
df = spark.read.format("delta").load(G + "ml_features")
last = df.agg(F.max("week")).first()[0]
test_start = last - timedelta(weeks=TEST_WEEKS - 1)
val_start = test_start - timedelta(weeks=VAL_WEEKS)
train = df.where(F.col("week") < val_start)
val = df.where((F.col("week") >= val_start) & (F.col("week") < test_start))
test = df.where(F.col("week") >= test_start)
periods = {"train_fin": str(val_start), "val_debut": str(val_start),
           "test_debut": str(test_start), "test_fin": str(last)}
print(f"train={train.count()} | validation={val.count()} (dès {val_start}) | test={test.count()} (dès {test_start})")


# ---------- Fonctions utiles ----------
def build_pipeline(v):
    return Pipeline(stages=[
        StringIndexer(inputCol="category", outputCol="category_idx", handleInvalid="keep"),
        VectorAssembler(inputCols=v["features"], outputCol="features"),
        GBTRegressor(featuresCol="features", labelCol="label", maxIter=v["iters"],
                     maxDepth=v["depth"], stepSize=v["step"],
                     minInstancesPerNode=v["min_inst"], seed=42),
    ])


def fit(v, data):
    label = F.log1p("units") if v["log"] else F.col("units")
    return build_pipeline(v).fit(data.withColumn("label", label))


def predict(model, v, data):
    p = model.transform(data)
    raw = F.expm1("prediction") if v["log"] else F.col("prediction")
    return p.withColumn("prediction", F.greatest(raw, F.lit(0.0)))   # pas de ventes négatives


def metrics(pred, col="prediction"):
    ev = lambda m: RegressionEvaluator(labelCol="units", predictionCol=col, metricName=m).evaluate(pred)
    wape = pred.agg(F.sum(F.abs(F.col("units") - F.col(col))) / F.sum("units")).first()[0]
    return {"rmse": ev("rmse"), "mae": ev("mae"), "wape": wape}


def to_csv(pred):
    rows = pred.select("week", "category", "units", "prediction").orderBy("week", "category").collect()
    return "week,category,units,prediction\n" + "\n".join(
        f"{r['week']},{r['category']},{r['units']},{r['prediction']:.2f}" for r in rows)


def log_metrics(prefix, m):
    mlflow.log_metrics({f"{prefix}_{k}": float(x) for k, x in m.items()})


BASELINES = {"baseline_comme_il_y_a_4_sem": f"lag_{H}", "baseline_moyenne_mobile": "mean4"}

# ---------- 1) Les baselines, notées sur la validation ----------
val_results = {}
for name, col in BASELINES.items():
    m = metrics(val.withColumn("pred", F.col(col)), "pred")
    with mlflow.start_run(run_name=name):
        mlflow.set_tag("stage", "validation")
        mlflow.log_params({"type": "baseline", "formule": col, "horizon_sem": H})
        log_metrics("val", m)
    val_results[name] = m

# ---------- 2) Les variantes, notées sur la validation ----------
for name, v in VARIANTS.items():
    model = fit(v, train)
    m = metrics(predict(model, v, val))
    imp = model.stages[-1].featureImportances.toArray()
    with mlflow.start_run(run_name=name):
        mlflow.set_tag("stage", "validation")
        mlflow.log_params({"type": "GBTRegressor", "horizon_sem": H, "log_cible": v["log"],
                           "max_depth": v["depth"], "max_iter": v["iters"], "step_size": v["step"],
                           "min_instances": v["min_inst"], "nb_variables": len(v["features"]),
                           "variables": ",".join(v["features"]), **periods})
        log_metrics("val", m)
        mlflow.log_dict({n: round(float(x), 4) for n, x in zip(v["features"], imp)},
                        "importance_variables.json")
    val_results[name] = m

print("\n=== VALIDATION (8 semaines avant le test) ===")
for name, m in val_results.items():
    print(f"{name:<30} RMSE={m['rmse']:7.2f}  MAE={m['mae']:7.2f}  WAPE={100 * m['wape']:5.1f} %")

# ---------- 3) Choix de la meilleure variante (sur la validation uniquement) ----------
best = min(VARIANTS, key=lambda n: val_results[n]["wape"])
bv = VARIANTS[best]
print(f"\nMeilleure variante sur la validation : {best}")

# ---------- 4) Réentraînement sur train + validation, puis test UNE seule fois ----------
final_model = fit(bv, train.unionByName(val))
test_pred = predict(final_model, bv, test)
test_m = metrics(test_pred)
test_base = {n: metrics(test.withColumn("pred", F.col(c)), "pred") for n, c in BASELINES.items()}

with mlflow.start_run(run_name=f"FINAL_{best}_test"):
    mlflow.set_tag("stage", "test")
    mlflow.log_params({"variante_choisie": best, "reentrainement": "train+validation", "horizon_sem": H, **periods})
    log_metrics("test", test_m)
    for n, m in test_base.items():
        log_metrics(f"test_{n}", m)
    mlflow.log_text(to_csv(test_pred), "test_predictions.csv")

print("\n=== TEST (mesuré une seule fois) ===")
for n, m in test_base.items():
    print(f"{n:<30} RMSE={m['rmse']:7.2f}  MAE={m['mae']:7.2f}  WAPE={100 * m['wape']:5.1f} %")
print(f"{'GBT ' + best:<30} RMSE={test_m['rmse']:7.2f}  MAE={test_m['mae']:7.2f}  WAPE={100 * test_m['wape']:5.1f} %")

test_pred.select("week", "category", "units", "prediction", F.col(f"lag_{H}").alias("pred_naive"),
                 F.col("mean4").alias("pred_mean4")) \
    .write.format("delta").mode("overwrite").save(G + "demand_forecast")
final_model.write().overwrite().save("s3a://lakehouse/models/gbt_demand")
print("Prévisions : gold/demand_forecast | modèle : models/gbt_demand | suivi : http://localhost:5000")