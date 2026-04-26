from pyspark.sql import SparkSession

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("GCP_Dataproc_SCD_Analysis") \
    .getOrCreate()

BUCKET = "bigdataiitm-22f3002680-us-central"
INPUT_PATH = f"gs://{BUCKET}/"
OUTPUT_PATH = f"gs://{BUCKET}/output/"

# Load Data into Temporary Views
def load_data():
    master = spark.read.csv(f"{INPUT_PATH}customer_master.csv", header=True, inferSchema=True)
    updates = spark.read.csv(f"{INPUT_PATH}customer_updates.csv", header=True, inferSchema=True)
    transactions = spark.read.csv(f"{INPUT_PATH}transactions.csv", header=True, inferSchema=True)
    
    master.createOrReplaceTempView("customer_master")
    updates.createOrReplaceTempView("customer_updates")
    transactions.createOrReplaceTempView("transactions")
    
    print("--- Customer Master (Before) ---")
    spark.sql("SELECT * FROM customer_master").show()

load_data()

# ==========================================
# Aggregation Queries
# ==========================================

# Query 1: Top 5 customers by total transaction amount
top_5_customers = spark.sql("""
    SELECT customer_id, ROUND(SUM(transaction_amount), 2) as total_amount
    FROM transactions
    GROUP BY customer_id
    ORDER BY total_amount DESC
    LIMIT 5
""")
print("--- Top 5 Customers ---")
top_5_customers.show()
top_5_customers.write.mode("overwrite").csv(f"{OUTPUT_PATH}top_5_customers", header=True)

# Query 2: Number of customers per city
cust_per_city = spark.sql("""
    SELECT city, COUNT(DISTINCT customer_id) as customer_count
    FROM transactions
    GROUP BY city
    ORDER BY customer_count DESC
""")
print("--- Customers per City ---")
cust_per_city.show()
cust_per_city.write.mode("overwrite").csv(f"{OUTPUT_PATH}customers_per_city", header=True)

# Query 3: Average transaction value overall
avg_trans = spark.sql("""
    SELECT ROUND(AVG(transaction_amount), 2) as avg_transaction_value
    FROM transactions
""")
print("--- Average Transaction Value ---")
avg_trans.show()
avg_trans.write.mode("overwrite").csv(f"{OUTPUT_PATH}avg_transaction_value", header=True)

# ==========================================
# SCD Type I (Overwrite)
# ==========================================

scd_type1 = spark.sql("""
    SELECT 
        m.customer_id,
        COALESCE(u.customer_name, m.customer_name) AS customer_name,
        COALESCE(u.city, m.city) AS city,
        COALESCE(u.dob, m.dob) AS dob,
        m.effective_date,
        m.expiry_date,
        m.current_flag
    FROM customer_master m
    LEFT JOIN customer_updates u ON m.customer_id = u.customer_id
""")

print("--- After SCD Type I ---")
scd_type1.show()
scd_type1.write.mode("overwrite").csv(f"{OUTPUT_PATH}customer_scd_type1", header=True)

# ==========================================
# SCD Type II (Historical)
# ==========================================

scd_type2 = spark.sql("""
    -- Step A: Keep records that have no updates
    SELECT * FROM customer_master
    WHERE customer_id NOT IN (SELECT customer_id FROM customer_updates)

    UNION ALL

    -- Step B: Expire the old records for customers who have updates
    SELECT 
        m.customer_id, m.customer_name, m.city, m.dob,
        m.effective_date, 
        CAST(u.change_date AS STRING) AS expiry_date, 
        0 AS current_flag
    FROM customer_master m
    JOIN customer_updates u ON m.customer_id = u.customer_id
    WHERE m.current_flag = 1

    UNION ALL

    -- Step C: Insert new records from the updates table
    SELECT 
        u.customer_id, u.customer_name, u.city, u.dob,
        CAST(u.change_date AS STRING) AS effective_date, 
        NULL AS expiry_date, 
        1 AS current_flag
    FROM customer_updates u
""")

print("--- After SCD Type II ---")
scd_type2.sort("customer_id", "effective_date").show()
scd_type2.write.mode("overwrite").csv(f"{OUTPUT_PATH}customer_scd_type2", header=True)

print("Job completed successfully. Outputs written to GCS.")
