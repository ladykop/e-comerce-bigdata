from pyspark.sql import functions as F
from common.spark_session import get_spark

spark = get_spark("gold-cube")
S = "s3a://lakehouse/silver/"
G = "s3a://lakehouse/gold/"


def read(name):
    return spark.read.format("delta").load(S + name).drop("silver_ts")


# Table de faits : une ligne par article vendu, avec les dimensions utiles
fact = (
    read("orders").where(~F.col("order_status").isin("canceled", "unavailable"))
    .join(read("order_items"), "order_id")
    .join(read("products").select("product_id", "product_category_name"), "product_id", "left")
    .join(read("ref_category"), "product_category_name", "left")
    .join(read("customers").select("customer_id", "customer_state"), "customer_id", "left")
    .select(
        "order_id",
        F.date_format("order_purchase_timestamp", "yyyy-MM").alias("month"),
        F.coalesce("category_en", "product_category_name", F.lit("unknown")).alias("category"),
        F.coalesce("customer_state", F.lit("??")).alias("customer_state"),
        "price",
    )
)
fact.write.format("delta").mode("overwrite").save(G + "fact_sales")
spark.read.format("delta").load(G + "fact_sales").createOrReplaceTempView("fact_sales")

# Le cube : toutes les combinaisons de agrégation (mois, catégorie, état)
cube = spark.sql("""
    SELECT month, category, customer_state,
           GROUPING(month)          AS g_month,
           GROUPING(category)       AS g_category,
           GROUPING(customer_state) AS g_state,
           COUNT(*)                 AS units,
           COUNT(DISTINCT order_id) AS orders,
           ROUND(SUM(price), 2)     AS revenue
    FROM fact_sales
    GROUP BY CUBE(month, category, customer_state)
""")
cube.write.format("delta").mode("overwrite").save(G + "sales_cube")
spark.read.format("delta").load(G + "sales_cube").createOrReplaceTempView("sales_cube")

print("lignes du cube :", spark.table("sales_cube").count())

print("--- Total général ---")
spark.sql("SELECT units, orders, revenue FROM sales_cube "
          "WHERE g_month=1 AND g_category=1 AND g_state=1").show()

print("--- Top 5 catégories ---")
spark.sql("SELECT category, units, revenue FROM sales_cube "
          "WHERE g_month=1 AND g_category=0 AND g_state=1 ORDER BY revenue DESC LIMIT 5").show(truncate=False)

print("--- Top 5 états ---")
spark.sql("SELECT customer_state, units, revenue FROM sales_cube "
          "WHERE g_month=1 AND g_category=1 AND g_state=0 ORDER BY revenue DESC LIMIT 5").show()

print("--- Evolution mensuelle (6 derniers mois) ---")
spark.sql("SELECT month, units, revenue FROM sales_cube "
          "WHERE g_month=0 AND g_category=1 AND g_state=1 ORDER BY month DESC LIMIT 6").show()

# Contrôle de cohérence : le total du cube doit égaler le total de la voie batch
cube_total = spark.sql("SELECT revenue FROM sales_cube WHERE g_month=1 AND g_category=1 AND g_state=1").first()[0]
batch_total = spark.read.format("delta").load(G + "sales_weekly_category").agg(F.sum("revenue")).first()[0]
print(f"Controle : cube={cube_total:.2f}  batch={batch_total:.2f}  ecart={abs(cube_total - batch_total):.2f}")