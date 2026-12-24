import re
import sys
from functools import reduce

from pyspark.sql import functions as F
from common.privacy import pseudonymize
from common.spark_session import get_spark

raw_unique = sys.argv[1]
dry_run = len(sys.argv) > 2 and sys.argv[2] == "--lecture"
if not re.fullmatch(r"[0-9a-f]{32}", raw_unique):
    sys.exit("Identifiant invalide : 32 caractères hexadécimaux attendus")

spark = get_spark("erase-customer")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
B, S = "s3a://lakehouse/bronze/", "s3a://lakehouse/silver/"

# 1) Retrouver les identifiants bruts de la personne (Bronze : zone restreinte)
raw_ids = sorted({r[0] for r in (
    spark.read.format("delta").load(B + "cdc_customers")
    .where(F.get_json_object("value", "$.after.customer_unique_id") == raw_unique)
    .select(F.get_json_object("value", "$.after.customer_id")).collect()) if r[0]})
needles = raw_ids + [raw_unique]
print("identifiants clients bruts retrouvés :", len(raw_ids))

# 2) Calculer les pseudonymes correspondants (même sel que le pipeline)
rows = [("unique", raw_unique)] + [("cid", x) for x in raw_ids]
hashed = spark.createDataFrame(rows, ["kind", "v"]).select("kind", pseudonymize("v").alias("h")).collect()
h_unique = [r["h"] for r in hashed if r["kind"] == "unique"][0]
h_cids = [r["h"] for r in hashed if r["kind"] == "cid"]


def count(path, cond):
    try:
        return spark.read.format("delta").load(path).where(cond).count()
    except Exception:
        return 0


in_h = F.col("customer_id").isin(h_cids) if h_cids else F.lit(False)
raw_cond = reduce(lambda a, b: a | b, [F.col("value").contains(x) for x in needles])


def report(label):
    print(f"--- {label} ---")
    print("silver/customers (CDC)          :", count(S + "customers", F.col("customer_unique_id") == h_unique))
    print("silver/orders (CDC)             :", count(S + "orders", in_h))
    print("silver/stream_orders            :", count(S + "stream_orders", in_h))
    print("silver/stream_orders_rejected   :", count(S + "stream_orders_rejected", in_h))
    print("bronze/stream_orders (brut)     :", count(B + "stream_orders", raw_cond))
    print("bronze/cdc_customers (brut)     :", count(B + "cdc_customers", raw_cond), "(purgé par la rétention Kafka)")


report("ETAT ACTUEL" if dry_run else "AVANT")
if dry_run:
    sys.exit(0)

# 3) Suppression dans les tables qui ne sont pas reconstruites depuis la source
if h_cids:
    ids = ", ".join(f"'{h}'" for h in h_cids)
    for t in ("stream_orders", "stream_orders_rejected"):
        try:
            spark.sql(f"DELETE FROM delta.`{S}{t}` WHERE customer_id IN ({ids})")
        except Exception as e:
            print(f"silver/{t} : suppression impossible ({type(e).__name__})")
cond = " OR ".join(f"value LIKE '%{x}%'" for x in needles)
spark.sql(f"DELETE FROM delta.`{B}stream_orders` WHERE {cond}")

# 4) Purge physique
for path in (S + "stream_orders", S + "stream_orders_rejected", B + "stream_orders"):
    try:
        spark.sql(f"VACUUM delta.`{path}` RETAIN 0 HOURS")
    except Exception as e:
        print(f"{path} : purge impossible ({type(e).__name__})")

report("APRES")