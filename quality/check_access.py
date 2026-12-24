import sys
from deltalake import DeltaTable

user, password = sys.argv[1], sys.argv[2]
opts = {"AWS_ENDPOINT_URL": "http://localhost:9000", "AWS_ACCESS_KEY_ID": user,
        "AWS_SECRET_ACCESS_KEY": password, "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true"}

print(f"--- accès de {user} ---")
for path in ("gold/sales_serving", "silver/orders", "bronze/cdc_customers"):
    try:
        n = DeltaTable(f"s3://lakehouse/{path}", storage_options=opts).to_pandas().shape[0]
        print(f"{path:<22} lecture OK ({n} lignes)")
    except Exception as e:
        print(f"{path:<22} REFUSÉE : {str(e)[:90]}")