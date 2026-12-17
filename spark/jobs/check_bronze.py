from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("check-bronze")

for name in ["cdc_orders", "stream_orders"]:
    path = f"s3a://lakehouse/bronze/{name}"
    try:
        df = spark.read.format("delta").load(path)
    except Exception:
        print(f"=== {name} : table absente (le job correspondant n'a jamais tourné) ===")
        continue
    print(f"=== {name} : {df.count()} lignes ===")
    df.groupBy("source").count().show()
    df.select("source", "ingestion_ts", "value").show(2, truncate=80)