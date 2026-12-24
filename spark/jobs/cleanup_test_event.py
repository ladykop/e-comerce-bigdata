from common.spark_session import get_spark

spark = get_spark("cleanup-test-event")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
B = "s3a://lakehouse/bronze/stream_orders"
S = "s3a://lakehouse/silver/stream_orders"
COND_B = "value LIKE '%\"product_id\": \"test\"%'"
COND_S = "product_id = 'test'"


def n(path, cond):
    return spark.read.format("delta").load(path).where(cond).count()


print("avant : bronze", n(B, COND_B), "| silver", n(S, COND_S))
spark.sql(f"DELETE FROM delta.`{B}` WHERE {COND_B}")
spark.sql(f"DELETE FROM delta.`{S}` WHERE {COND_S}")
for p in (B, S):
    spark.sql(f"VACUUM delta.`{p}` RETAIN 0 HOURS")
print("après : bronze", n(B, COND_B), "| silver", n(S, COND_S))
