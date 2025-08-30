from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, DoubleType

spark = SparkSession.builder \
    .appName("PaymentsToHDFS") \
    .getOrCreate()

payments_schema = StructType() \
    .add("payment_id", StringType()) \
    .add("order_id", StringType()) \
    .add("amount", DoubleType()) \
    .add("currency", StringType()) \
    .add("method", StringType()) \
    .add("status", StringType()) \
    .add("timestamp", StringType()) \
    .add("transaction_ref", StringType()) \
    .add("card_last4", StringType()) \
    .add("gateway", StringType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:29092") \
    .option("subscribe", "payments_topic") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), payments_schema).alias("data")) \
    .select("data.*")

parsed.writeStream \
    .format("json") \
    .option("path", "hdfs://namenode:8020/spark/payments") \
    .option("checkpointLocation", "hdfs://namenode:8020/spark/checkpoints/payments") \
    .outputMode("append") \
    .start() \
    .awaitTermination()
