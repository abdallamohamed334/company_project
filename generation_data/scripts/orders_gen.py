from faker import Faker
from random import randint, uniform, choice
from datetime import timedelta
import json, os, sys

faker = Faker()

# نحدد مسار الإخراج من argument أو نخليه الافتراضي بتاع Airflow container
OUTPUT_DIR = sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_orders(n=5):
    data = []
    for _ in range(n):
        created = faker.date_time_between(start_date="-30d", end_date="now")
        delivered = created + timedelta(minutes=randint(20, 90))
        data.append({
            "order_id": f"ORD{randint(10000,99999)}",
            "user_id": f"USR{randint(1000,9999)}",
            "restaurant_id": f"RES{randint(100,999)}",
            "status": choice(["PLACED", "PREPARING", "OUT_FOR_DELIVERY", "DELIVERED", "CANCELLED"]),
            "created_at": created.isoformat(),
            "delivered_at": delivered.isoformat(),
            "amount": round(uniform(50, 500), 2),
            "currency": "EGP",
            "payment_method": choice(["credit_card", "cash", "wallet"]),
            "items": [
                {
                    "item_id": f"ITM{randint(100,999)}",
                    "name": faker.word(),
                    "quantity": randint(1, 3),
                    "price": round(uniform(10, 100), 2)
                }
                for _ in range(randint(1, 5))
            ],
            "delivery_address": faker.address(),
            "notes": choice(["", "No onions please", "Extra spicy", "Leave at the door"])
        })
    return data

if __name__ == "__main__":
    orders = generate_orders(15)
    output_file = os.path.join(OUTPUT_DIR, "orders.json")
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(orders, f, indent=4, ensure_ascii=False)
    print(f"✅ orders.json generated at {output_file}")
