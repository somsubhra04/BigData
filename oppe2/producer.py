from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta

spark = SparkSession.builder \
    .appName("AirQualityProducer") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Load Data
input_path = "gs://bigdataiitm-22f3002680-us-central/globalAirQuality.csv"
df = spark.read.csv(input_path, header=True, inferSchema=True)

print(f"Raw row count: {df.count()}")

# Drop bad rows 
# Required columns must be non-null and numeric pollutants must be non-negative
required_cols = ["timestamp", "city", "country", "aqi",
                 "pm25", "pm10", "no2", "so2", "o3", "co"]

clean_df = df.dropna(subset=required_cols)

# Parse timestamp: handles ISO-8601 with microseconds
clean_df = clean_df.withColumn("ts", to_timestamp(col("timestamp")))
clean_df = clean_df.filter(col("ts").isNotNull())

# Drop rows with negative/invalid pollutant values
clean_df = clean_df.filter(
    (col("aqi")  >= 0) &
    (col("pm25") >= 0) &
    (col("pm10") >= 0) &
    (col("no2")  >= 0) &
    (col("so2")  >= 0) &
    (col("o3")   >= 0) &
    (col("co")   >= 0)
)

print(f"After cleaning: {clean_df.count()} rows")

#Normalize to hour 
# Eg: timestamps like "2025-11-04 18:25:17.554219" → "2025-11-04 18:00:00"
clean_df = clean_df.withColumn("hour_ts", date_trunc("hour", col("ts")))

# Deduplicate: same city + hour → keep the first record by original timestamp
dedup_window = Window.partitionBy("city", "hour_ts").orderBy("ts")
clean_df = clean_df \
    .withColumn("rn", row_number().over(dedup_window)) \
    .filter(col("rn") == 1) \
    .drop("rn", "ts", "timestamp")

print(f"After dedup (one row per city per hour): {clean_df.count()} rows")

# Build full city × hour grid and forward-fill gaps 
# Collect all distinct cities with their metadata
cities_df = clean_df.select(
    "city", "country", "latitude", "longitude"
).distinct()

# Determine global time range
time_bounds = clean_df.agg(
    min("hour_ts").alias("min_ts"),
    max("hour_ts").alias("max_ts")
).collect()[0]

min_ts = time_bounds["min_ts"]
max_ts = time_bounds["max_ts"]

print(f"Time range: {min_ts}  →  {max_ts}")

# Generate every hour in the range as a DataFrame
all_hours = []
cur = min_ts
while cur <= max_ts:
    all_hours.append((cur,))
    cur += timedelta(hours=1)

hours_df = spark.createDataFrame(all_hours, StructType([
    StructField("hour_ts", TimestampType())
]))

print(f"Total hours in range: {hours_df.count()}")

# Cross join: every city × every hour (50 cities × ~360 hours = ~18 000 rows)
grid_df = cities_df.crossJoin(hours_df)

# Left join with actual data to expose gaps (nulls where data is missing)
value_cols = ["aqi", "pm25", "pm10", "no2", "so2", "o3", "co",
              "temperature", "humidity", "wind_speed"]

joined_df = grid_df.join(
    clean_df.select("city", "hour_ts", *value_cols),
    on=["city", "hour_ts"],
    how="left"
)

# Forward-fill: for each city, carry last known non-null value forward
fill_window = Window \
    .partitionBy("city") \
    .orderBy("hour_ts") \
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)

for c in value_cols:
    joined_df = joined_df.withColumn(
        c, last(col(c), ignorenulls=True).over(fill_window)
    )

# Drop rows at the very start of the series where no previous value exists
joined_df = joined_df.dropna(subset=value_cols)

print(f"After gap-fill: {joined_df.count()} rows (should be ~18000)")

# Prepare final DataFrame sorted by time
final_df = joined_df \
    .withColumnRenamed("hour_ts", "event_timestamp") \
    .select(
        "city", "country", "latitude", "longitude",
        col("pm25").cast(DoubleType()),
        col("pm10").cast(DoubleType()),
        col("no2").cast(DoubleType()),
        col("so2").cast(DoubleType()),
        col("o3").cast(DoubleType()),
        col("co").cast(DoubleType()),
        col("aqi").cast(IntegerType()),
        col("temperature").cast(DoubleType()),
        col("humidity").cast(DoubleType()),
        col("wind_speed").cast(DoubleType()),
        "event_timestamp"
    ) \
    .orderBy("event_timestamp", "city")   # chronological order for stream simulation

# Publishing to Kafka
kafka_df = final_df.select(
    col("city").alias("key"),                          # partition by city
    to_json(struct("*")).alias("value")
)

kafka_df.write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "10.128.0.5:9092") \
    .option("topic", "air-quality") \
    .save()

print("All records published to Kafka topic: air-quality")
spark.stop()
