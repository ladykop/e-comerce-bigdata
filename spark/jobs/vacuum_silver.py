from common.spark_session import get_spark

spark = get_spark("vacuum-silver")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

TABLES = ["orders", "order_items", "order_payments", "customers", "products", "sellers"]
for zone in ("silver", "silver_staging"):
    for t in TABLES:
        spark.sql(f"VACUUM delta.`s3a://lakehouse/{zone}/{t}` RETAIN 0 HOURS")
        print(f"{zone}/{t} : anciens fichiers supprimés")

# Preuve : la version d'origine (avant pseudonymisation) n'est plus lisible
try:
    spark.read.format("delta").option("versionAsOf", 0).load("s3a://lakehouse/silver/customers").count()
    print("ATTENTION : la version 0 de silver/customers est encore lisible")
except Exception:
    print("OK : la version 0 de silver/customers n'est plus lisible")