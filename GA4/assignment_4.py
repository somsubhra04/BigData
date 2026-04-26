from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, DateType

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("GCS_Dataproc_Assignment_4") \
    .getOrCreate()

bucket = "gs://bigdataiitm-22f3002680-us-central"

# load datasets
customers_df = spark.read.csv(f"{bucket}/customer_dataset.csv", header=True, inferSchema=True)
transactions_df = spark.read.csv(f"{bucket}/transaction_dataset.csv", header=True, inferSchema=True)

print("Customer Schema:")
customers_df.printSchema()
print("Transaction Sample:")
transactions_df.show(5)

# Data Cleaning & Transformations

# Standardize City Names (Title Case & Specific Mapping)
customers_df = customers_df.withColumn("city", F.initcap(F.col("city")))
customers_df = customers_df.withColumn("city", 
    F.when(F.col("city") == "Cochin", "Kochi").otherwise(F.col("city")))

# Transaction Data Cleaning
# Handle Date format and Amount type
transactions_df = transactions_df.withColumn("transaction_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd")) \
                                 .withColumn("transaction_amount", F.col("transaction_amount").cast(DoubleType()))

# Identify Invalid Records (Rules: Missing keys, Amount <= 0, Malformed Date)
invalid_trans = transactions_df.filter(
    F.col("customer_id").isNull() | 
    F.col("transaction_id").isNull() | 
    (F.col("transaction_amount") <= 0) | 
    F.col("transaction_date").isNull()
)

invalid_cust = customers_df.filter(
    F.col("customer_id").isNull() | 
    F.col("city").isNull() | 
    F.col("status").isNull()
)

# Handle Duplicates
cleaned_customers = customers_df.dropDuplicates()
cleaned_transactions = transactions_df.subtract(invalid_trans).dropDuplicates()

# Referential Integrity (Filter transactions where customer_id exists in customers)
valid_customer_ids = cleaned_customers.select("customer_id").distinct()
cleaned_transactions = cleaned_transactions.join(valid_customer_ids, "customer_id", "inner")

# Column Transformations-
# Conditional Column & Month Extraction
cleaned_transactions = cleaned_transactions.withColumn("amount_category", 
    F.when(F.col("transaction_amount") < 500, "Low")
    .when(F.col("transaction_amount") < 2000, "Medium")
    .otherwise("High")) \
    .withColumn("transaction_month", F.month(F.col("transaction_date")))

# Joins
joined_data = cleaned_transactions.join(cleaned_customers, "customer_id", "inner")

# Aggregations
# Total and avg per customer
agg_customer = joined_data.groupBy("customer_id", "customer_name") \
    .agg(F.sum("transaction_amount").alias("total_amount"), 
         F.avg("transaction_amount").alias("avg_amount"))

# Total per city
agg_city = joined_data.groupBy("city").agg(F.sum("transaction_amount").alias("city_total"))

# Top 3 customers
top_3_customers = agg_customer.orderBy(F.desc("total_amount")).limit(3)

print("SOME EXAMPLES BELOW AFTER TRANSFORMATION")
print("--- LOG: SOME INVALID RECORDS DETECTED ---")
invalid_trans.show(5)

print("--- LOG: SOME CLEANED DATA SAMPLES ---")
cleaned_transactions.show(5)

print("--- LOG: SOME JOINED DATASET SAMPLES ---")
joined_data.select("customer_id", "customer_name", "transaction_amount").show(5)

print("--- LOG: SOME AGGREGATE RESULTS (TOP 3 CUSTOMERS) ---")
top_3_customers.show()

# Outputs to GCS
# using overwrite to allow re-runs
cleaned_customers.write.mode("overwrite").csv(f"{bucket}/outputs/cleaned_customers")
cleaned_transactions.write.mode("overwrite").csv(f"{bucket}/outputs/cleaned_transactions")
invalid_trans.write.mode("overwrite").csv(f"{bucket}/outputs/invalid_rows")
joined_data.write.mode("overwrite").csv(f"{bucket}/outputs/joined_data")
agg_customer.write.mode("overwrite").csv(f"{bucket}/outputs/aggregates/customer_totals")
agg_city.write.mode("overwrite").csv(f"{bucket}/outputs/aggregates/city_totals")

print("Processing Complete. Files saved to GCS.")
spark.stop()
