from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("check-privacy")
S = "s3a://lakehouse/silver/"

cust = spark.read.format("delta").load(S + "customers")
orders = spark.read.format("delta").load(S + "orders")

print("colonnes de customers :", cust.columns)
dropped = [c for c in ("customer_zip_code_prefix", "customer_city") if c in cust.columns]
print("colonnes à minimiser encore présentes :", dropped)
for c in dropped:
    print(f"  valeurs non nulles dans {c} :", cust.where(F.col(c).isNotNull()).count())
print("longueurs de customer_id (customers) :", [r[0] for r in cust.select(F.length("customer_id")).distinct().collect()])
print("longueurs de customer_unique_id      :", [r[0] for r in cust.select(F.length("customer_unique_id")).distinct().collect()])
print("longueurs de customer_id (orders)    :", [r[0] for r in orders.select(F.length("customer_id")).distinct().collect()])
print("commandes sans client correspondant  :", orders.join(cust, "customer_id", "left_anti").count())
cust.select("customer_id", "customer_unique_id", "customer_state").show(3, truncate=30)

try:
    stream = spark.read.format("delta").load(S + "stream_orders")
    print("longueurs de customer_id (stream_orders) :",
          [r[0] for r in stream.select(F.length("customer_id")).distinct().collect()])
except Exception:
    print("stream_orders : table absente")

print("--- Bronze (brut, accès à restreindre) ---")
(spark.read.format("delta").load("s3a://lakehouse/bronze/cdc_customers")
    .select(F.get_json_object("value", "$.after.customer_id").alias("customer_id_brut"))
    .show(2, truncate=40))