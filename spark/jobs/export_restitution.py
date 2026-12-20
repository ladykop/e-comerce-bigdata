from common.spark_session import get_spark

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