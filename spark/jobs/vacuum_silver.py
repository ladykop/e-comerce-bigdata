from common.spark_session import get_spark

spark = get_spark("vacuum-silver")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

TABLES = ["orders", "order_items", "order_payments", "customers", "products", "sellers"]
for zone in ("silver", "silver_staging"):
    for t in TABLES:
        spark.sql(f"VACUUM delta.`s3a://lakehouse/{zone}/{t}` RETAIN 0 HOURS")
        print(f"{zone}/{t} : anciens fichiers supprimés")

# Preuve : on lit une vraie valeur de la version d'origine (avant pseudonymisation)
try:
    row = (spark.read.format("delta").option("versionAsOf", 0)
           .load("s3a://lakehouse/silver/customers").select("customer_id").first())
    print(f"ATTENTION : version 0 lisible (identifiant de {len(row[0])} caractères)")
except Exception:
    print("OK : la version 0 de silver/customers n'est plus lisible")