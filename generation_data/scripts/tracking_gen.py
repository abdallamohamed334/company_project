from faker import Faker
from random import randint, uniform, choice
import json, os, sys

faker = Faker()

# نحدد مسار الإخراج من argument أو نخليه الافتراضي بتاع Airflow container
OUTPUT_DIR = sys.argv[1] if len(sys.argv) > 1 else "/opt/airflow/output"
os.makedirs(OUTPUT_DIR, exist_ok=True)

def generate_tracking(n=5):
    data = []
    for _ in range(n):
        locations = [
            {
                "lat": round(uniform(29.9, 30.1), 5),
                "lon": round(uniform(31.2, 31.4), 5),
                "ts": faker.date_time_between(start_date="-1d", end_date="now").isoformat(),
                "speed_kmh": round(uniform(10, 80), 1)
            }
            for _ in range(randint(3, 7))
        ]
        data.append({
            "order_id": f"ORD{randint(10000,99999)}",
            "captain_id": f"CAP{randint(100,999)}",
            "vehicle_type": choice(["bike", "car", "scooter"]),
            "current_status": choice(["ASSIGNED", "PICKED_UP", "NEARBY", "DELIVERED"]),
            "battery_level": randint(20, 100),
            "location_updates": locations
        })
    return data

if __name__ == "__main__":
    tracking = generate_tracking(15)
    output_file = os.path.join(OUTPUT_DIR, "tracking.json")
    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(tracking, f, indent=4, ensure_ascii=False)
    print(f"✅ tracking.json generated at {output_file}")
