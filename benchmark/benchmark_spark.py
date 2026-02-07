import time
import glob
from pyspark.sql import SparkSession
from pyspark.sql.functions import month, col, sum, avg, count, lit
from functools import reduce

# 1. Setup Spark
conf = SparkSession.builder \
    .appName("Benchmark-Spark") \
    .config("spark.driver.memory", "8g") \
    .config("spark.executor.memory", "8g") \
    .config("spark.master", "local[*]") \
    .getOrCreate()

print("Spark Session Created. Fixing Schema Drift Manually...")

start_time = time.time()

# 2. The "Manual Merge" Strategy
# Since Spark refuses to merge Int32 and Int64 automatically, we do it ourselves.
parquet_files = glob.glob("./data/*.parquet")
dfs = []

for file in parquet_files:
    # Read one file at a time
    temp_df = conf.read.parquet(file)
    
    # FORCE cast the problem columns to Long (BigInt) immediately
    # This standardizes every file to the same schema before merging
    temp_df = temp_df \
        .withColumn("PULocationID", col("PULocationID").cast("long")) \
        .withColumn("DOLocationID", col("DOLocationID").cast("long")) \
        .withColumn("VendorID", col("VendorID").cast("long")) \
        .withColumn("payment_type", col("payment_type").cast("long")) \
        .withColumn("RatecodeID", col("RatecodeID").cast("long")) \
        .withColumn("passenger_count", col("passenger_count").cast("double"))

    dfs.append(temp_df)

# Combine all standardized DFs into one big DF
df = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), dfs)

print(f"Merged {len(parquet_files)} files. Running Benchmark...")

# 3. The Heavy Lift (Same Logic as before)
result = df.withColumn("pickup_month", month(col("tpep_pickup_datetime"))) \
    .groupBy("PULocationID", "pickup_month") \
    .agg(
        avg("trip_distance").alias("avg_distance"),
        sum("total_amount").alias("total_revenue"),
        count("*").alias("trip_count")
    ) \
    .orderBy(col("total_revenue").desc())

# 4. Trigger Action
top_20 = result.limit(20).collect()

end_time = time.time()

print(f"Spark Finished in: {end_time - start_time:.4f} seconds")
print(f"Top Result: Location {top_20[0]['PULocationID']} made ${top_20[0]['total_revenue']:.2f}")

conf.stop()