from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType
import sys

# Optimized Spark Session
spark = (SparkSession.builder
    .appName("OPPE_1")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .getOrCreate())

# GCS Paths
INPUT_PATH = "gs://bigdataiitm-22f3002680-us-central/Train_details_22122017.csv"
OUTPUT_PATH = "gs://bigdataiitm-22f3002680-us-central/output_results"

# Load Data
df = spark.read.csv(INPUT_PATH, header=True, inferSchema=True)

# Data Cleaning & Validation
def clean_data(df):
    # Remove header rows if repeated and nulls
    df = df.filter((col("Train No") != "Train No") & col("Train No").isNotNull())
    
    # Standardize time format (ensure HH:mm:ss)
    # The dataset uses H:mm:ss sometimes, we need to pad it
    def format_time(c):
        return when(length(col(c)) < 8, lpad(col(c), 8, "0")).otherwise(col(c))
    
    return df.withColumn("Arrival time", format_time("Arrival time")) \
             .withColumn("Departure Time", format_time("Departure Time"))

df_clean = clean_data(df)

# Stop Duration Calculation (Section A)
def get_seconds(time_col):
    # Convert HH:mm:ss to total seconds
    parts = split(col(time_col), ":")
    return (parts.getItem(0).cast("int") * 3600 + 
            parts.getItem(1).cast("int") * 60 + 
            parts.getItem(2).cast("int"))

# Calculate duration in minutes
# If departure < arrival, it's a cross-midnight stop (+24 hours)
# Terminal stations (00:00:00) result in 0 or Null duration
df_duration = df_clean.withColumn("arr_sec", get_seconds("Arrival time")) \
    .withColumn("dep_sec", get_seconds("Departure Time")) \
    .withColumn("duration_sec", 
        when((col("Arrival time") == "00:00:00") | (col("Departure Time") == "00:00:00"), 0)
        .when(col("dep_sec") >= col("arr_sec"), col("dep_sec") - col("arr_sec"))
        .otherwise((col("dep_sec") + 86400) - col("arr_sec"))) \
    .withColumn("stop_duration_minutes", col("duration_sec") / 60)

# Aggregations (Section A & B)
station_stats = df_duration.groupBy("Station Name").agg(
    count("*").alias("total_stoppages"),
    min("stop_duration_minutes").alias("min_stop"),
    max("stop_duration_minutes").alias("max_stop"),
    avg("stop_duration_minutes").alias("avg_stop"),
    sum("stop_duration_minutes").alias("total_stop_duration"),
    expr("percentile_approx(stop_duration_minutes, 0.9)").alias("90th_percentile")
)

# Identify Top 5 Stations
top_5_stations = station_stats.orderBy(desc("total_stoppages")).limit(5)
top_5_list = [row['Station Name'] for row in top_5_stations.collect()]

# Section B: max > 3 * avg
anomalous_stations = station_stats.filter(col("max_stop") > (col("avg_stop") * 3))

# Sliding Window Analysis (Section B - 2 hour window)
# Analysis for the #1 Top Station
target_station = top_5_list[0]
window_spec = Window.partitionBy("Station Name").orderBy("arr_sec").rangeBetween(0, 7200)

window_analysis = df_duration.filter(col("Station Name") == target_station) \
    .withColumn("trains_in_2hr", count("Train No").over(window_spec)) \
    .select(max("trains_in_2hr")).collect()[0][0]

print(f"Max trains in 2hr window at {target_station}: {window_analysis}")

# Save Results (Section C)
# Coalesce to 1 to ensure a single CSV for the Cloud Function trigger
station_stats.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_PATH)

spark.stop()
