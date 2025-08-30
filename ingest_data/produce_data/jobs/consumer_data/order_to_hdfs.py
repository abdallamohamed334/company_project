from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, DoubleType, ArrayType, IntegerType

spark = SparkSession.builder \
    .appName("OrdersToHDFS") \
    .getOrCreate()

items_schema = StructType() \
    .add("item_id", StringType()) \
    .add("name", StringType()) \
    .add("quantity", IntegerType()) \
    .add("price", DoubleType())

orders_schema = StructType() \
    .add("order_id", StringType()) \
    .add("user_id", StringType()) \
    .add("restaurant_id", StringType()) \
    .add("status", StringType()) \
    .add("created_at", StringType()) \
    .add("delivered_at", StringType()) \
    .add("amount", DoubleType()) \
    .add("currency", StringType()) \
    .add("payment_method", StringType()) \
    .add("items", ArrayType(items_schema)) \
    .add("delivery_address", StringType()) \
    .add("notes", StringType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:29092") \
    .option("subscribe", "orders_topic") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), orders_schema).alias("data")) \
    .select("data.*")

parsed.writeStream \
    .format("json") \
    .option("path", "hdfs://namenode:8020/spark/orders") \
    .option("checkpointLocation", "hdfs://namenode:8020/spark/checkpoints/orders") \
    .outputMode("append") \
    .start() \
    .awaitTermination()
