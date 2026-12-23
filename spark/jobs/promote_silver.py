from common.spark_session import get_spark

spark = get_spark("promote-silver")
for t in ["orders", "order_items", "order_payments", "customers", "products", "sellers"]:
    df = spark.read.format("delta").load(f"s3a://lakehouse/silver_staging/{t}")
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"s3a://lakehouse/silver/{t}")
    print(f"{t}: promue en Silver ({df.count()} lignes)")