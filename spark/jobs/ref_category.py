from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("ref-category")

raw = (
    spark.read.option("header", True)
    .option("recursiveFileLookup", "true")                 # cherche dans les sous-dossiers
    .option("pathGlobFilter", "product_category_name_translation.csv")
    .csv("/opt/data/olist")
    .toDF("product_category_name", "product_category_name_english")  # robuste au caractère BOM
)

bronze = raw.withColumn("ingestion_ts", F.current_timestamp()).withColumn("source", F.lit("file_olist"))
bronze.write.format("delta").mode("overwrite").save("s3a://lakehouse/bronze/ref_category")

silver = (
    spark.read.format("delta").load("s3a://lakehouse/bronze/ref_category")
    .select(
        F.trim("product_category_name").alias("product_category_name"),
        F.trim("product_category_name_english").alias("category_en"),
    )
    .dropDuplicates(["product_category_name"])
)
silver.write.format("delta").mode("overwrite").save("s3a://lakehouse/silver/ref_category")
print(f"ref_category : {silver.count()} catégories en Silver")