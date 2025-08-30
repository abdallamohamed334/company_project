from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_date, current_timestamp, to_timestamp,
    datediff, floor, explode, max as spark_max
)

# ------------------------------
# ✅ إنشاء SparkSession
# ------------------------------
spark = SparkSession.builder \
    .appName("Filter and Export Multiple Files") \
    .getOrCreate()

# ------------------------------
# ✅ قراءة وتصفية Customers
# ------------------------------
customers_path = "hdfs://namenode:8020/spark/customers/part-00000-3a4bbdad-eb6c-41db-b3ec-c08c63a2ab1f-c000.json"
customers_df = spark.read.json(customers_path)

customers_filtered = customers_df \
    .filter((col("loyalty_points") > 1000) & (col("birthdate").isNotNull())) \
    .withColumn("age", floor(datediff(current_date(), col("birthdate")) / 365)) \
    .filter((col("age") >= 10) & (col("age") <= 100)) \
    .filter(col("is_active") == True)

# ------------------------------
# ✅ قراءة وتصفية Orders
# ------------------------------
orders_path = "hdfs://namenode:8020/spark/orders/part-00000-c0ae55f3-b3a6-4112-b88b-45fec8f2f55d-c000.json"
orders_df = spark.read.json(orders_path)

orders_filtered = orders_df \
    .filter(col("amount") > 100) \
    .filter(col("status") == "DELIVERED") \
    .withColumn("created_at_ts", to_timestamp(col("created_at"))) \
    .filter(datediff(current_date(), col("created_at_ts")) <= 30)

# ✅ تفجير items إلى جدول order_items
order_items = orders_filtered \
    .select(col("order_id"), explode(col("items")).alias("item")) \
    .select(
        col("order_id"),
        col("item.item_id").alias("item_id"),
        col("item.name").alias("item_name"),
        col("item.quantity").alias("quantity"),
        col("item.price").alias("price")
    )

# ✅ جدول الطلبات بدون items
orders_clean = orders_filtered.drop("items")

# ------------------------------
# ✅ قراءة وتصفية Payments
# ------------------------------
payments_path = "hdfs://namenode:8020/spark/payments/part-00000-9a4c7629-9fa4-461e-8f3f-8f8053546039-c000.json"
payments_df = spark.read.json(payments_path)

payments_filtered = payments_df \
    .filter((col("status") == "SUCCESS") & (col("method") != "cash") & (col("amount") > 50))

# ------------------------------
# ✅ قراءة وتصفية Captains (Tracking)
# ------------------------------
captains_path = "hdfs://namenode:8020/spark/captains/part-00000-7b6cdb01-b899-40c1-89c9-47d111efe395-c000.json"
captains_df = spark.read.json(captains_path)

# 🔹 استخراج أحدث timestamp لكل order_id
exploded_locations = captains_df \
    .withColumn("location", explode(col("location_updates"))) \
    .withColumn("location_ts", to_timestamp(col("location.ts")))

latest_updates = exploded_locations.groupBy("order_id") \
    .agg(spark_max("location_ts").alias("latest_ts"))

# 🔹 تصفية captains حسب البطارية والحالة وآخر تحديث خلال آخر 24 ساعة
captains_filtered = captains_df \
    .filter((col("battery_level") >= 30) & (col("current_status") == "PICKED_UP")) \
    .join(latest_updates, on="order_id") \
    .filter((current_timestamp() - col("latest_ts")).cast("long") <= 86400)

# ✅ تفجير location_updates إلى جدول منفصل tracking_updates
tracking_updates = captains_df \
    .select("order_id", "captain_id", explode(col("location_updates")).alias("location")) \
    .select(
        col("order_id"),
        col("captain_id"),
        col("location.lat").alias("lat"),
        col("location.lon").alias("lon"),
        to_timestamp(col("location.ts")).alias("timestamp"),
        col("location.speed_kmh").alias("speed_kmh")
    )

# ------------------------------
# ✅ إعداد الاتصال بقاعدة PostgreSQL
# ------------------------------
jdbc_url = "jdbc:postgresql://host.docker.internal:5432/mydb"
connection_properties = {
    "user": "myuser",
    "password": "password",
    "driver": "org.postgresql.Driver"
}

# ------------------------------
# ✅ تصدير الجداول إلى PostgreSQL
# ------------------------------
customers_filtered.write.jdbc(url=jdbc_url, table="customers", mode="overwrite", properties=connection_properties)

orders_clean.write.jdbc(url=jdbc_url, table="orders", mode="overwrite", properties=connection_properties)
order_items.write.jdbc(url=jdbc_url, table="order_items", mode="overwrite", properties=connection_properties)

payments_filtered.write.jdbc(url=jdbc_url, table="payments", mode="overwrite", properties=connection_properties)

captains_filtered.drop("location_updates").write.jdbc(
    url=jdbc_url,
    table="tracking",
    mode="overwrite",
    properties=connection_properties
)

tracking_updates.write.jdbc(url=jdbc_url, table="tracking_updates", mode="overwrite", properties=connection_properties)

# ------------------------------
# ✅ إنهاء الجلسة
# ------------------------------
spark.stop()
