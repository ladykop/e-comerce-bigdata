from common.spark_session import get_spark
from pyspark.sql import functions as F

spark = get_spark("export-restitution")
G = "s3a://lakehouse/gold/"
URL = "jdbc:postgresql://postgres:5432/restitution"

TABLES = {
    "gold_sales_serving": "sales_serving",         # ventes hebdomadaires (batch + speed)
    "gold_sales_cube": "sales_cube",               # cube analytique
    "gold_demand_forecast": "demand_forecast",     # prévisions et baselines
}

for pg_table, delta_name in TABLES.items():
    df = spark.read.format("delta").load(G + delta_name)
    (df.write.format("jdbc")
        .option("url", URL).option("dbtable", pg_table)
        .option("user", "shop").option("password", "shop")
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")        # garde les vues : on vide la table sans la supprimer
        .mode("overwrite").save())
    print(f"{pg_table} : {df.count()} lignes exportées")

(spark.range(1).select(F.current_timestamp().alias("exported_at"))
    .write.format("jdbc")
    .option("url", URL).option("dbtable", "export_log")
    .option("user", "shop").option("password", "shop")
    .option("driver", "org.postgresql.Driver")
    .mode("append").save())
print("export_log : horodatage enregistré")