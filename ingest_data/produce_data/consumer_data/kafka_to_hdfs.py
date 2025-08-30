from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, BooleanType, ArrayType

spark = SparkSession.builder \
    .appName("KafkaToHDFS_All") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ------------------ Customers Schema ------------------
customers_schema = StructType() \
    .add("user_id", StringType()) \
    .add("name", StringType()) \
    .add("gender", StringType()) \
    .add("birthdate", StringType()) \
    .add("phone", StringType()) \
    .add("email", StringType()) \
    .add("city", StringType()) \
    .add("address", StringType()) \
    .add("country", StringType()) \
    .add("registered_at", StringType()) \
    .add("preferred_language", StringType()) \
    .add("loyalty_points", IntegerType()) \
    .add("is_active", BooleanType())
         

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:29092") \
    .option("subscribe", "customers_topic") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), customers_schema).alias("data")) \
    .select("data.*")

parsed.writeStream \
    .format("json") \
    .option("path", "hdfs://namenode:8020/spark/customers") \
    .option("checkpointLocation", "hdfs://namenode:8020/spark/checkpoints/customers") \
    .outputMode("append") \
    .start() \
    .awaitTermination()
