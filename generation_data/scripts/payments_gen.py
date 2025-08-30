from faker import Faker
from random import randint, uniform, choice
import json, os, sys

faker = Faker()

# نحدد مسار الإخراج من argument أو نخليه الافتراضي بتاع Airflow container
OUTPUT_DIR = sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_payments(n=5):
    data = []
    for _ in range(n):
        data.append({
            "payment_id": f"PAY{randint(10000,99999)}",
            "order_id": f"ORD{randint(10000,99999)}",
            "amount": round(uniform(50, 500), 2),
            "currency": "EGP",
            "method": choice(["credit_card", "cash", "wallet", "paypal"]),
            "status": choice(["SUCCESS", "FAILED", "PENDING"]),
            "timestamp": faker.date_time_between(start_date="-30d", end_date="now").isoformat(),
            "transaction_ref": faker.uuid4(),
            "card_last4": str(randint(1000,9999)) if choice([True, False]) else None,
            "gateway": choice(["Stripe", "Paymob", "PayPal", "Fawry"])
        })
    return data

if __name__ == "__main__":
    payments = generate_payments(15)
    output_file = os.path.join(OUTPUT_DIR, "payments.json")
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(payments, f, indent=4, ensure_ascii=False)
    print(f"✅ payments.json generated at {output_file}")
