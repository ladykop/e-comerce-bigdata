from common.catalog import COLUMNS, TABLES
from common.spark_session import get_spark

spark = get_spark("build-catalog")
BASE = "s3a://lakehouse/"
URL = "jdbc:postgresql://postgres:5432/restitution"

tables_rows, columns_rows = [], []
for path, meta in TABLES.items():
    full = BASE + path
    try:
        df = spark.read.format("delta").load(full)
    except Exception:
        print(f"{path} : absente, ignorée")
        continue
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{full}`").first()
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{full}` LIMIT 1").first()
    fields = df.schema.fields
    documented = sum(1 for f in fields if f.name in COLUMNS)
    tables_rows.append((meta["layer"], path, meta["description"], meta["source"], meta["owner"],
                        meta["refresh"], meta["personal_data"], meta["access"], df.count(),
                        round(detail["sizeInBytes"] / 1e6, 2), hist["timestamp"], int(hist["version"]),
                        documented, len(fields)))
    for f in fields:
        desc, pii = COLUMNS.get(f.name, ("A documenter", "a classer"))
        columns_rows.append((meta["layer"], path, f.name, f.dataType.simpleString(), desc, pii))


def save(rows, names, table):
    (spark.createDataFrame(rows, names).write.format("jdbc")
        .option("url", URL).option("dbtable", table)
        .option("user", "shop").option("password", "shop")
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true").mode("overwrite").save())


save(tables_rows, ["layer", "table_path", "description", "source", "owner", "refresh", "personal_data",
                   "access", "row_count", "size_mb", "last_update", "delta_version",
                   "documented_columns", "total_columns"], "catalog_tables")
save(columns_rows, ["layer", "table_path", "column_name", "data_type", "description", "pii_class"],
     "catalog_columns")

doc = sum(r[12] for r in tables_rows)
tot = sum(r[13] for r in tables_rows)
print(f"catalogue : {len(tables_rows)} tables, {tot} colonnes, {100 * doc / tot:.1f} % documentées")
missing = sorted({r[2] for r in columns_rows if r[4] == "A documenter"})
print("colonnes à documenter :", missing)