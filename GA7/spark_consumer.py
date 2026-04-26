import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Initialize Spark 4.x Session
spark = SparkSession.builder \
    .appName("KafkaSparkStreaming_GA7") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", IntegerType()),
    StructField("value", StringType()),
    StructField("source", StringType())
])

KAFKA_BROKER = "10.128.0.5:9092"

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", "gec_stream") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# Parse the binary Kafka 'value' into our schema
parsed_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", current_timestamp())

# Group by 10s Window and Source (For Task 5 requirements)
windowed_counts = parsed_df \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(
        window(col("timestamp"), "10 seconds"),
        col("source")
    ) \
    .count() \
    .select(
        col("window.start").alias("start_time"),
        col("source"),
        col("count")
    )

# Write to console every 5 seconds
query = windowed_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .trigger(processingTime='5 seconds') \
    .start()

query.awaitTermination()
