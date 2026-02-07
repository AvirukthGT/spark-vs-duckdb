import duckdb
import time

print("DuckDB Connection Created. Reading Data...")

start_time = time.time()

# DuckDB can query parquet files directly using SQL syntax

query = """
    SELECT 
        PULocationID,
        MONTH(tpep_pickup_datetime) as pickup_month,
        AVG(trip_distance) as avg_distance,
        SUM(total_amount) as total_revenue,
        COUNT(*) as trip_count
    FROM read_parquet('./data/*.parquet')
    GROUP BY PULocationID, pickup_month
    ORDER BY total_revenue DESC
    LIMIT 20
"""

# execute() runs the query, fetchall() brings data into Python
result = duckdb.sql(query).fetchall()

end_time = time.time()

print(f"DuckDB Finished in: {end_time - start_time:.4f} seconds")
print(f"Top Result: Location {result[0][0]} made ${result[0][3]:.2f}")