"""
Experiment 3 - Multi-Format Export & Verification (Parquet, Avro, JSON, CSV)
Demonstrates DataFrame.write() and DataFrame.read() across storage formats in HDFS,
caches the cleaned DataFrame so the Spark UI Storage tab is populated,
and runs RDD + SparkSQL + Window queries for DAG visualization proofs.
"""
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType


def main():
    keep_ui = "--keep-ui" in sys.argv

    spark = (
        SparkSession.builder
        .appName("Ex3-MultiFormat-Write-And-DAG")
        .master("local[*]")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    base = "hdfs://localhost:9000/user/hadoop_62/assignment3"
    input_path = f"{base}/input/online_retail.csv"
    formats_dir = f"{base}/formats"

    # Load, cast, clean, and cache so Storage tab is populated in Spark UI
    raw_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )
    sales_df = (
        raw_df
        .filter(F.col("CustomerID").isNotNull())
        .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss").cast(TimestampType()))
        .withColumn("Quantity", F.col("Quantity").cast(IntegerType()))
        .withColumn("UnitPrice", F.col("UnitPrice").cast(DoubleType()))
        .filter((F.col("Quantity") > 0) & (F.col("UnitPrice") > 0))
        .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
        .cache()
    )
    sales_df.createOrReplaceTempView("sales_view")
    record_count = sales_df.count()
    print(f"=== Loaded & Cached Cleaned Sales DataFrame: {record_count} rows ===")

    # Run analytical SQL + window query (produces rich multi-stage DAG in Spark UI)
    print("\n=== Country Revenue & Window Rank Query ===")
    rank_df = spark.sql("""
        WITH cust_country AS (
            SELECT Country, CustomerID, ROUND(SUM(Revenue), 2) AS total_spending
            FROM sales_view
            GROUP BY Country, CustomerID
        )
        SELECT
            Country,
            CustomerID,
            total_spending,
            RANK() OVER (PARTITION BY Country ORDER BY total_spending DESC) AS rank_num
        FROM cust_country
        ORDER BY Country, rank_num
    """)
    rank_df.show()

    # Write cleaned sales_df in all 4 formats using DataFrame.write
    targets = {
        "parquet": f"{formats_dir}/parquet",
        "avro": f"{formats_dir}/avro",
        "json": f"{formats_dir}/json",
        "csv": f"{formats_dir}/csv",
    }

    print("=== Writing DataFrame to HDFS in 4 Formats ===")
    t0 = time.time()
    sales_df.write.mode("overwrite").parquet(targets["parquet"])
    print(f"  [OK] Parquet -> {targets['parquet']} ({time.time() - t0:.2f}s)")

    t0 = time.time()
    sales_df.write.mode("overwrite").format("avro").save(targets["avro"])
    print(f"  [OK] Avro    -> {targets['avro']} ({time.time() - t0:.2f}s)")

    t0 = time.time()
    sales_df.coalesce(1).write.mode("overwrite").json(targets["json"])
    print(f"  [OK] JSON    -> {targets['json']} ({time.time() - t0:.2f}s)")

    t0 = time.time()
    sales_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(targets["csv"])
    print(f"  [OK] CSV     -> {targets['csv']} ({time.time() - t0:.2f}s)")

    # Read back all 4 formats and verify schema & row counts
    print("\n=== Reload & Row Count Verification ===")
    pq_cnt = spark.read.parquet(targets["parquet"]).count()
    av_cnt = spark.read.format("avro").load(targets["avro"]).count()
    js_cnt = spark.read.json(targets["json"]).count()
    cs_cnt = spark.read.option("header", "true").option("inferSchema", "true").csv(targets["csv"]).count()

    print(f"  Parquet read-back count : {pq_cnt}")
    print(f"  Avro    read-back count : {av_cnt}")
    print(f"  JSON    read-back count : {js_cnt}")
    print(f"  CSV     read-back count : {cs_cnt}")

    if keep_ui:
        print("SPARK_UI_READY", flush=True)
        time.sleep(45)

    spark.stop()


if __name__ == "__main__":
    main()
