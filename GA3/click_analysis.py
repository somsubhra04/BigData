from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import sys

# Initialize Spark
spark = SparkSession.builder.appName("TimeBinning").getOrCreate()
sc = spark.sparkContext

# Dynamic paths based on the bucket created in the shell script
BUCKET = "bigdataiitm-22f3002680-us-central" 
INPUT_PATH = f"gs://{BUCKET}/input/sample_clicks.txt"
RDD_OUT = f"gs://{BUCKET}/output/rdd_results"
DF_OUT = f"gs://{BUCKET}/output/df_results"

def map_to_bin(timestamp_str):
    try:
        dt = datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")
        hour = dt.hour
        if 0 <= hour < 6: return "0-6 hours"
        if 6 <= hour < 12: return "6-12 hours"
        if 12 <= hour < 18: return "12-18 hours"
        return "18-24 hours"
    except:
        return "Unknown"

# RDD APPROACH
# 1. Read text 2. Filter Header 3. Split 4. Map to Bin 5. Reduce
raw_data = sc.textFile(INPUT_PATH)
header = raw_data.first()

rdd_results = raw_data.filter(lambda line: line != header) \
    .map(lambda line: line.split(",")) \
    .map(lambda parts: (map_to_bin(parts[1]), 1)) \
    .reduceByKey(lambda a, b: a + b)

rdd_results.saveAsTextFile(RDD_OUT)

# DATAFRAME APPROACH
df = spark.read.option("header", "true").csv(INPUT_PATH)

df_final = df.withColumn("hour", F.hour(F.col("timestamp"))) \
    .withColumn("time_bin", 
        F.when((F.col("hour") < 6), "0-6 hours")
         .when((F.col("hour") < 12), "6-12 hours")
         .when((F.col("hour") < 18), "12-18 hours")
         .otherwise("18-24 hours")
    ) \
    .groupBy("time_bin").count()

df_final.write.mode("overwrite").csv(DF_OUT)

spark.stop()
