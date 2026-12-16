import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer
from sqlalchemy import create_engine

TOPIC = "shop.stream.orders"

# 1) On récupère de vrais produits et clients depuis PostgreSQL
engine = create_engine("postgresql+psycopg2://shop:shop@localhost:5432/shopdb")
products = pd.read_sql(
    """
    SELECT p.product_id,
           COALESCE(t.product_category_name_english, 'unknown') AS category,
           AVG(i.price) AS price
    FROM products p
    JOIN order_items i ON i.product_id = p.product_id
    LEFT JOIN product_category_name_translation t
           ON t.product_category_name = p.product_category_name
    GROUP BY p.product_id, category
    """,
    engine,
).to_dict("records")
customers = pd.read_sql("SELECT customer_id FROM customers", engine)["customer_id"].tolist()
print(f"{len(products)} produits et {len(customers)} clients chargés")

# 2) Producteur Kafka (on passe par le port 29092, accessible depuis Windows)
producer = Producer({"bootstrap.servers": "localhost:29092"})


def make_event():
    p = random.choice(products)
    qty = random.choices([1, 2, 3, 4], weights=[70, 20, 7, 3])[0]
    price = round(float(p["price"]) * random.uniform(0.9, 1.1), 2)
    return {
        "order_id": uuid.uuid4().hex,
        "customer_id": random.choice(customers),
        "product_id": p["product_id"],
        "category": p["category"],
        "quantity": qty,
        "unit_price": price,
        "total": round(price * qty, 2),
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


parser = argparse.ArgumentParser()
parser.add_argument("--rate", type=float, default=5, help="événements par seconde")
parser.add_argument("--count", type=int, default=0, help="nombre total (0 = infini)")
args = parser.parse_args()

sent = 0
try:
    while args.count == 0 or sent < args.count:
        event = make_event()
        producer.produce(TOPIC, key=event["order_id"], value=json.dumps(event))
        producer.poll(0)
        sent += 1
        if sent % 50 == 0:
            print(f"{sent} événements envoyés")
        time.sleep(1 / args.rate)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print(f"Terminé : {sent} événements envoyés")