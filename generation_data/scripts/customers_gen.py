from faker import Faker
from random import randint, choice
import json, os, sys

faker = Faker()

# لو مستخدم مرر باراميتر في BashOperator هيتخزن هنا
OUTPUT_DIR = sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_customers(n=5):
    data = []
    for _ in range(n):
        data.append({
            "user_id": f"USR{randint(1000,9999)}",
            "name": faker.name(),
            "gender": choice(["Male", "Female"]),
            "birthdate": faker.date_of_birth(minimum_age=18, maximum_age=60).strftime("%Y-%m-%d"),
            "phone": faker.phone_number(),
            "email": faker.email(),
            "city": faker.city(),
            "address": faker.address(),
            "country": faker.country(),
            "registered_at": faker.date_time_between(start_date="-2y", end_date="now").isoformat(),
            "preferred_language": choice(["Arabic", "English"]),
            "loyalty_points": randint(0, 5000),
            "is_active": choice([True, False])
        })
    return data

if __name__ == "__main__":
    customers = generate_customers(20)
    output_file = os.path.join(OUTPUT_DIR, "customers.json")
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(customers, f, indent=4, ensure_ascii=False)
    print(f"✅ customers.json generated at {output_file}")
