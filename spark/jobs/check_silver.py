from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("check-silver")
orders = spark.read.format("delta").load("s3a://lakehouse/silver/orders")
orders.printSchema()
orders.groupBy("order_status").count().orderBy(F.desc("count")).show()
print("order_id nuls :", orders.where("order_id IS NULL").count())
print("dates d'achat nulles :", orders.where("order_purchase_timestamp IS NULL").count())

products = spark.read.format("delta").load("s3a://lakehouse/silver/products")
print("products sans category :", products.where("product_category_name IS NULL").count())
print("products avec product_weight_g nul :", products.where("product_weight_g IS NULL").count())