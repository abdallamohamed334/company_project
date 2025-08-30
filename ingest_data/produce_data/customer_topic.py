from kafka import KafkaProducer
import json

# إعداد المنتج (Producer)
producer = KafkaProducer(
    bootstrap_servers='broker:29092',#localhost:9092
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# اقرأ البيانات من ملف JSON
with open(r'/opt/airflow/output/customers.json/customers.json', 'r', encoding='utf-8') as fp:
    data = json.load(fp)

# تأكد إن البيانات قائمة
if isinstance(data, dict):
    students = data.get("students", [data])  # لو dict جواها قائمة
elif isinstance(data, list):
    students = data
else:
    raise ValueError("⚠️ الملف مش في شكل List أو Dict مناسب")

# ابعت كل طالب للـ Kafka Topic
for student in students:
    producer.send(
        'customers_topic',
        key=student["user_id"].encode("utf-8"),   # المفتاح يبقى user_id
        value=student
    )
    print(f"✅ Sent customers: {student['user_id']}")

producer.flush()
