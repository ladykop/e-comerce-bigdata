import json
import sys
from pathlib import Path
import os

import great_expectations as gx
import great_expectations.expectations as gxe
from deltalake import DeltaTable

ZONE = sys.argv[1] if len(sys.argv) > 1 else "silver"

# Accès à MinIO depuis ton PC
STORAGE = {
    "AWS_ENDPOINT_URL": os.environ.get("S3_ENDPOINT", "http://localhost:9000"),
    "AWS_ACCESS_KEY_ID": "minioadmin",
    "AWS_SECRET_ACCESS_KEY": "minioadmin",
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

STATUSES = ["delivered", "shipped", "canceled", "unavailable",
            "invoiced", "processing", "created", "approved"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]

# Les règles de qualité, table par table
RULES = {
    "orders": [
        gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
        gxe.ExpectColumnValuesToBeUnique(column="order_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
        gxe.ExpectColumnValuesToBeInSet(column="order_status", value_set=STATUSES),
        gxe.ExpectColumnValuesToNotBeNull(column="order_purchase_timestamp"),
    ],
    "order_items": [
        gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="product_id"),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "order_item_id"]),
        gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0, strict_min=True),
        gxe.ExpectColumnValuesToBeBetween(column="freight_value", min_value=0),
    ],
    "order_payments": [
        gxe.ExpectColumnValuesToNotBeNull(column="order_id"),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "payment_sequential"]),
        gxe.ExpectColumnValuesToBeInSet(column="payment_type", value_set=PAYMENT_TYPES),
        gxe.ExpectColumnValuesToBeBetween(column="payment_value", min_value=0),
    ],
    "customers": [
        gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
        gxe.ExpectColumnValuesToBeUnique(column="customer_id"),
        gxe.ExpectColumnValueLengthsToEqual(column="customer_state", value=2),
    ],
    "products": [
        gxe.ExpectColumnValuesToNotBeNull(column="product_id"),
        gxe.ExpectColumnValuesToBeUnique(column="product_id"),
        # ~1,8 % de catégories manquantes dans Olist : on tolère jusqu'à 3 %
        gxe.ExpectColumnValuesToNotBeNull(column="product_category_name", mostly=0.97),
        gxe.ExpectColumnValuesToBeBetween(column="product_weight_g", min_value=0),
    ],
    "sellers": [
        gxe.ExpectColumnValuesToNotBeNull(column="seller_id"),
        gxe.ExpectColumnValuesToBeUnique(column="seller_id"),
        gxe.ExpectColumnValueLengthsToEqual(column="seller_state", value=2),
    ],
}

context = gx.get_context(mode="ephemeral")
source = context.data_sources.add_pandas("silver")
report, all_ok = {}, True
frames = {}

for table, expectations in RULES.items():
    df = DeltaTable(f"s3://lakehouse/{ZONE}/{table}", storage_options=STORAGE).to_pandas()
    frames[table] = df

    asset = source.add_dataframe_asset(name=table)
    batch_def = asset.add_batch_definition_whole_dataframe(f"{table}_batch")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})

    suite = gx.ExpectationSuite(name=f"{table}_suite")
    for e in expectations:
        suite.add_expectation(e)
    result = batch.validate(suite)

    print(f"\n=== {table} ({len(df)} lignes) : {'OK' if result.success else 'ECHEC'} ===")
    details = []
    for r in result.results:
        cfg = r.expectation_config
        col = cfg.kwargs.get("column") or cfg.kwargs.get("column_list")
        bad = r.result.get("unexpected_count", 0)
        pct = r.result.get("unexpected_percent", 0) or 0
        mark = "✔" if r.success else "✘"
        print(f"  {mark} {cfg.type} sur {col} : {bad} lignes hors règle ({pct:.2f} %)")
        details.append({"expectation": cfg.type, "column": str(col),
                        "success": bool(r.success), "unexpected_count": bad,
                        "unexpected_percent": pct})
    report[table] = {"rows": len(df), "success": bool(result.success), "checks": details}
    all_ok = all_ok and result.success

Path("quality/reports").mkdir(parents=True, exist_ok=True)
# Intégrité référentielle : chaque commande doit avoir un client
missing = int((~frames["orders"]["customer_id"].isin(frames["customers"]["customer_id"])).sum())
print(f"\n=== Intégrité référentielle : commandes sans client = {missing} : {'OK' if missing == 0 else 'ECHEC'} ===")
report["integrite_orders_customers"] = {"orphelins": missing, "success": missing == 0}
all_ok = all_ok and missing == 0

Path(f"quality/reports/{ZONE}_report.json").write_text(
    json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"\nRapport enregistré : quality/reports/{ZONE}_report.json")
sys.exit(0 if all_ok else 1)