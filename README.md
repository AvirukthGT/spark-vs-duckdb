# Spark vs. DuckDB: The Local ETL Benchmark

![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![DuckDB](https://img.shields.io/badge/DuckDB-1.1.0-yellow)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange)
![Docker](https://img.shields.io/badge/Docker-Enabled-blue)

> **The Hypothesis:** "Do we really need the overhead of a distributed engine (Spark) for datasets that fit on a single machine, or can a modern in-process OLAP engine (DuckDB) outperform it?"

This repository contains the code, data acquisition scripts, and benchmark results of a stress test performed on **1 Year of NYC Yellow Taxi Data (~40 Million Rows)**.

---

## The Architecture

The experiment processes 12 months of Parquet data. The challenge was **Schema Drift**: inconsistent data types (`INT32` vs `INT64`) across different months.

```mermaid
flowchart TD
    Data[NYC Taxi Data<br/>12 Parquet Files<br/>~40M Rows] --> Challenge{The Challenge:<br/>Schema Drift}
    
    Challenge -- INT32 / INT64 Mix --> Spark
    Challenge -- INT32 / INT64 Mix --> DuckDB

    subgraph Spark_Cluster [Goliath: Apache Spark]
        direction TB
        Spark[PySpark Container]
        Err[Vectorized Reader Crash]
        Fix[Manual Schema Enforcement]
        SparkEngine[JVM Executor]
        
        Spark --> Err
        Err --> Fix
        Fix --> SparkEngine
    end

    subgraph DuckDB_Local [David: DuckDB]
        direction TB
        DuckDB[DuckDB In-Process]
        Auto[Auto-Schema Inference]
        Vector[Vectorized Execution]
        
        DuckDB --> Auto
        Auto --> Vector
    end

    SparkEngine -- 5.20s --> Result1[Aggregated Report]
    Vector -- 0.17s --> Result2[Aggregated Report]

    style DuckDB_Local fill:#e1f5fe,stroke:#01579b
    style Spark_Cluster fill:#fff3e0,stroke:#e65100

```

---

## Experimental Setup

* **Hardware:** Custom Workstation (Intel Core Ultra 7 265K, 32GB RAM).
* **Dataset:** 2023 NYC Yellow Taxi Trip Data (Parquet).
* **Task:** Group by `PULocationID` & `Month`, calculate `Avg Distance` & `Total Revenue`.

---

## The Struggle: Apache Spark

Spark's optimized Vectorized Reader **crashed** immediately due to schema mismatches between files.

### The Error

```text
org.apache.spark.SparkException: Parquet column cannot be converted in file... 
Column: [PULocationID], Expected: bigint, Found: INT32.

```

### The Fix (Code Complexity)

To make Spark run, I had to disable vectorization and manually cast columns in a Python loop before merging.

```python
# The workaround required to fix Schema Drift in PySpark
parquet_files = glob.glob("./data/*.parquet")
dfs = []

for file in parquet_files:
    # Force read and cast per file
    temp_df = conf.read.parquet(file) \
        .withColumn("PULocationID", col("PULocationID").cast("long")) \
        .withColumn("VendorID", col("VendorID").cast("long")) \
        .withColumn("payment_type", col("payment_type").cast("long"))
    dfs.append(temp_df)

# Reduce/Union all dataframes
df = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), dfs)

```

---

## The Winner: DuckDB

DuckDB handled the schema drift automatically. No loops, no manual casting, no JVM tuning.

### The Solution (Simplicity)

```python
import duckdb

# DuckDB handles the wildcard and schema unification automatically
query = """
    SELECT 
        PULocationID,
        MONTH(tpep_pickup_datetime) as pickup_month,
        AVG(trip_distance) as avg_distance,
        SUM(total_amount) as total_revenue,
        COUNT(*) as trip_count
    FROM read_parquet('./data/*.parquet')
    GROUP BY ALL
    ORDER BY total_revenue DESC
    LIMIT 20
"""
result = duckdb.sql(query).fetchall()

```

---

## Benchmark Results

| Metric | **Apache Spark** | **DuckDB** | **Difference** |
| --- | --- | --- | --- |
| **Execution Time** | `5.2043s` | `0.1689s` | **~30x Faster** |
| **Setup Time** | ~45 mins (Docker/JVM/Tuning) | ~2 mins (Pip install) | **Instant** |
| **Lines of Code** | 60+ (with fixes) | 15 (SQL wrapper) | **4x Less Code** |
| **Schema Handling** | Manual Fix Required  | Automatic  | **Better DX** |

> **Verdict:** For single-node data engineering pipelines (up to ~100GB), the overhead of Spark is unjustified. DuckDB offers superior Developer Experience (DX) and raw performance.

---

## How to Reproduce

1. **Clone the repo:**
```bash
git clone [https://github.com/AvirukthGT/spark-vs-duckdb.git](https://github.com/AvirukthGT/spark-vs-duckdb.git)
cd spark-vs-duckdb

```


2. **Download Data (Python Script):**
```bash
python scripts/download_data.py

```


3. **Run DuckDB Benchmark:**
```bash
pip install duckdb
python benchmark/benchmark_duckdb.py

```


4. **Run Spark Benchmark (Docker):**
```bash
docker-compose up -d
docker exec -it spark-benchmark spark-submit benchmark/benchmark_spark.py

```



---

## About Me

**Avirukth Gurulingegowda Thadaklur** *Data Engineer | Master of Data Science @ Monash University*

I specialize in building high-performance data pipelines and stress-testing modern data tools. I am passionate about optimizing ETL workflows and solving real-world infrastructure challenges.

* **Looking for:** Data Engineering opportunities.
* **Contact:** [avirukth@gmail.com](mailto:avirukth@gmail.com)
* **LinkedIn:** [linkedin.com/in/avirukth-thadaklur](www.linkedin.com/in/avirukth-thadaklur)




