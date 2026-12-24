import json
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:29092"})
event = {"order_id": uuid.uuid4().hex, "customer_id": sys.argv[1], "product_id": "test",
         "category": "health_beauty", "quantity": 1, "unit_price": 50.0, "total": 50.0,
         "event_ts": datetime.now(timezone.utc).isoformat()}
p.produce("shop.stream.orders", key=event["order_id"], value=json.dumps(event))
p.flush()
print("événement envoyé pour", sys.argv[1])