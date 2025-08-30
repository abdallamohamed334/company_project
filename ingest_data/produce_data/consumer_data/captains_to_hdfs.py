from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType, ArrayType

spark = SparkSession.builder \
    .appName("CaptainsToHDFS") \
    .getOrCreate()

location_schema = StructType() \
    .add("lat", DoubleType()) \
    .add("lon", DoubleType()) \
    .add("ts", StringType()) \
    .add("speed_kmh", DoubleType())

captains_schema = StructType() \
    .add("order_id", StringType()) \
    .add("captain_id", StringType()) \
    .add("vehicle_type", StringType()) \
    .add("current_status", StringType()) \
    .add("battery_level", IntegerType()) \
    .add("location_updates", ArrayType(location_schema))

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:29092") \
    .option("subscribe", "captains_topic") \
    .option("startingOffsets", "earliest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), captains_schema).alias("data")) \
    .select("data.*")

parsed.writeStream \
    .format("json") \
    .option("path", "hdfs://namenode:8020/spark/captains") \
    .option("checkpointLocation", "hdfs://namenode:8020/spark/checkpoints/captains") \
    .outputMode("append") \
    .start() \
    .awaitTermination()
