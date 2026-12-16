from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine, text

engine = create_engine("postgresql+psycopg2://shop:shop@localhost:5432/shopdb")
DATA = Path("data/olist")

# rglob cherche aussi dans les sous-dossiers
csvs = [c for c in sorted(DATA.rglob("*.csv")) if "geolocation" not in c.name]
if not csvs:
    raise SystemExit(f"Aucun CSV trouvé dans {DATA.resolve()} : vérifie le dossier.")

for csv in csvs:
    table = csv.stem.replace("olist_", "").replace("_dataset", "")
    df = pd.read_csv(csv)
    df.to_sql(table, engine, if_exists="replace", index=False, chunksize=10_000)
    print(f"{table}: {len(df)} lignes")

# Clés primaires : Debezium en a besoin pour suivre correctement les changements.
pks = {
    "orders": "order_id",
    "customers": "customer_id",
    "products": "product_id",
    "sellers": "seller_id",
    "order_items": "order_id, order_item_id",
}
with engine.begin() as conn:
    for table, cols in pks.items():
        conn.execute(text(f"ALTER TABLE {table} ADD PRIMARY KEY ({cols})"))
print("Clés primaires ajoutées")