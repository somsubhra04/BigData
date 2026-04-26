from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

spark = SparkSession.builder \
    .appName("AirQualityRankingStream") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read stream from Kafka 
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "10.128.0.5:9092") \
    .option("subscribe", "air-quality") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "5000") \
    .load()

# Parse JSON payload 
schema = StructType([
    StructField("city",             StringType()),
    StructField("country",          StringType()),
    StructField("latitude",         DoubleType()),
    StructField("longitude",        DoubleType()),
    StructField("pm25",             DoubleType()),
    StructField("pm10",             DoubleType()),
    StructField("no2",              DoubleType()),
    StructField("so2",              DoubleType()),
    StructField("o3",               DoubleType()),
    StructField("co",               DoubleType()),
    StructField("aqi",              IntegerType()),
    StructField("temperature",      DoubleType()),
    StructField("humidity",         DoubleType()),
    StructField("wind_speed",       DoubleType()),
    StructField("event_timestamp",  TimestampType())
])

parsed_df = raw_df \
    .selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("d")) \
    .select("d.*") \
    .filter(                                      # drop parse failures
        col("city").isNotNull() &
        col("event_timestamp").isNotNull() &
        col("aqi").isNotNull()
    )

# 8-hour sliding window aggregation
# No watermark, we use complete mode → memory sink, so all data is kept
windowed_agg = parsed_df \
    .groupBy(
        window(col("event_timestamp"), "8 hours", "1 hour"),  # 8-hr window, 1-hr slide
        col("city"),
        col("country")
    ) \
    .agg(
        # V1: average AQI over the 8-hour window
        round(avg("aqi"), 2).alias("V1_avg_aqi"),

        # V2: max pollutant spike = greatest of the per-pollutant maxima
        # (takes the single worst reading across all 6 pollutants in the window)
        round(
            greatest(
                max("pm25"),
                max("pm10"),
                max("no2"),
                max("so2"),
                max("o3"),
                max("co")
            ), 3
        ).alias("V2_max_spike")
    )

# Write to in-memory table
# complete mode ensures the memory table always holds the full picture
# so the SQL ranking query below always sees all cities in every window
query = windowed_agg \
    .writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("city_air_quality") \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", "/tmp/chk_airquality") \
    .start()

print("\n Streaming started. Rankings will print every 35 seconds...\n")

# Poll loop: rank cities per window and display
poll_num = 0
while query.isActive:
    time.sleep(35)
    poll_num += 1

    print(f"\n{'='*90}")
    print(f"  POLL #{poll_num}  —  City Rankings per 8-Hour Window  (V1=Avg AQI, V2=Max Pollutant Spike)")
    print(f"{'='*90}")

    try:
        ranked_df = spark.sql("""
            SELECT
                DATE_FORMAT(window.start, 'yyyy-MM-dd HH:mm')  AS window_start,
                DATE_FORMAT(window.end,   'yyyy-MM-dd HH:mm')  AS window_end,
                DENSE_RANK() OVER (
                    PARTITION BY window
                    ORDER BY V1_avg_aqi ASC, V2_max_spike ASC
                )                                               AS rank,
                city,
                country,
                V1_avg_aqi,
                V2_max_spike
            FROM city_air_quality
            ORDER BY window_start, rank
        """)

        # Showing how many windows and cities are currently tracked
        window_count = spark.sql(
            "SELECT COUNT(DISTINCT window) FROM city_air_quality"
        ).collect()[0][0]

        cities_per_window = spark.sql("""
            SELECT window.start AS ws, COUNT(DISTINCT city) AS city_count
            FROM city_air_quality
            GROUP BY window
            ORDER BY ws DESC
            LIMIT 3
        """)

        print(f"  Windows tracked so far: {window_count}")
        print(f"  Cities per latest 3 windows:")
        cities_per_window.show(truncate=False)

        print(f"\n  Full rankings (latest window first):")
        ranked_df.show(200, truncate=False)

    except Exception as e:
        print(f"  Memory table not ready yet: {e}")

query.awaitTermination()
