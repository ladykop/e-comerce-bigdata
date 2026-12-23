from pyspark.sql import Window
from pyspark.sql import functions as F
from common.spark_session import get_spark
from common.privacy import pseudonymize

# Pour chaque table : clé primaire, colonnes (nom -> type) et colonnes de date à convertir
SPEC = {
    "orders": {
        "pk": ["order_id"],
        "hash": ["customer_id"],
        "cols": {
            "order_id": "string", "customer_id": "string", "order_status": "string",
            "order_purchase_timestamp": "string", "order_approved_at": "string",
            "order_delivered_carrier_date": "string",
            "order_delivered_customer_date": "string",
            "order_estimated_delivery_date": "string",
        },
        "ts": ["order_purchase_timestamp", "order_approved_at",
               "order_delivered_carrier_date", "order_delivered_customer_date",
               "order_estimated_delivery_date"],
    },
    "order_items": {
        "pk": ["order_id", "order_item_id"],
        "cols": {
            "order_id": "string", "order_item_id": "bigint", "product_id": "string",
            "seller_id": "string", "shipping_limit_date": "string",
            "price": "double", "freight_value": "double",
        },
        "ts": ["shipping_limit_date"],
    },
    "order_payments": {
        "pk": ["order_id", "payment_sequential"],
        "cols": {
            "order_id": "string", "payment_sequential": "bigint",
            "payment_type": "string", "payment_installments": "bigint",
            "payment_value": "double",
        },
        "ts": [],
    },
    "customers": {
        "pk": ["customer_id"],
        "hash": ["customer_id", "customer_unique_id"],
        "drop": ["customer_zip_code_prefix", "customer_city"],
        "cols": {
            "customer_id": "string", "customer_unique_id": "string",
            "customer_zip_code_prefix": "bigint", "customer_city": "string",
            "customer_state": "string",
        },
        "ts": [],
    },
    "products": {
        "pk": ["product_id"],
        "cols": {
            "product_id": "string", "product_category_name": "string",
            "product_name_lenght": "double", "product_description_lenght": "double",
            "product_photos_qty": "double", "product_weight_g": "double",
            "product_length_cm": "double", "product_height_cm": "double",
            "product_width_cm": "double",
        },
        "ts": [],
    },
    "sellers": {
        "pk": ["seller_id"],
        "cols": {
            "seller_id": "string", "seller_zip_code_prefix": "bigint",
            "seller_city": "string", "seller_state": "string",
        },
        "ts": [],
    },
}

spark = get_spark("silver-cdc")

for table, spec in SPEC.items():
    bronze = spark.read.format("delta").load(f"s3a://lakehouse/bronze/cdc_{table}")

    # 1) Parser le JSON Debezium : operation, ancienne ligne (before), nouvelle ligne (after)
    struct = "struct<" + ",".join(f"{c}:{t}" for c, t in spec["cols"].items()) + ">"
    event_ddl = f"op string, before {struct}, after {struct}"

    events = (
        bronze.select("offset", F.from_json("value", event_ddl).alias("e"))
        .where(F.col("e.op").isNotNull())   # ignore les messages vides (tombstones)
        .select("offset", F.col("e.op").alias("op"),
                F.col("e.before").alias("before"), F.col("e.after").alias("after"))
    )

    # 2) Dédoublonner : pour chaque clé, garder l'événement le plus récent (offset le plus grand)
    for k in spec["pk"]:
        events = events.withColumn(
            f"_k_{k}", F.coalesce(F.col(f"after.{k}"), F.col(f"before.{k}"))
        )
    w = Window.partitionBy(*[f"_k_{k}" for k in spec["pk"]]).orderBy(F.col("offset").desc())
    latest = events.withColumn("rn", F.row_number().over(w)).where("rn = 1")

    # 3) Retirer les lignes supprimées, puis ne garder que les colonnes utiles
    silver = latest.where("op != 'd'").select("after.*")

    # 4) Typer les dates
    for c in spec["ts"]:
        silver = silver.withColumn(c, F.to_timestamp(F.col(c)))

        # RGPD : pseudonymisation des identifiants et minimisation des champs
    for c in spec.get("hash", []):
        silver = silver.withColumn(c, pseudonymize(c))
    silver = silver.drop(*spec.get("drop", []))

    silver = silver.withColumn("silver_ts", F.current_timestamp())

    path = f"s3a://lakehouse/silver_staging/{table}"
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    print(f"{table}: {spark.read.format('delta').load(path).count()} lignes en Silver")