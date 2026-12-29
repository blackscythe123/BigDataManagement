"""
Experiment 3 - Part 3: Spark DataFrames
Dataset: online_retail.csv (GlobalMart Inc.)
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType


def main():
    spark = (
        SparkSession.builder
        .appName("Ex3-Part3-DataFrames")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    hdfs_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/input/online_retail.csv"

    # 1. DataFrame Creation & Exploration
    retail_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(hdfs_path)
    )
    print("=== 1. Schema & Exploration ===")
    retail_df.printSchema()
    retail_df.show(5, truncate=False)
    print(f"Total records loaded: {retail_df.count()}")

    # 2. Column Selection & Manipulation
    manip_df = (
        retail_df.select("InvoiceNo", "StockCode", "Description", "Quantity", "UnitPrice", "CustomerID", "Country")
        .withColumnRenamed("UnitPrice", "Unit_Price")
        .withColumn("Revenue", F.round(F.col("Quantity") * F.col("Unit_Price"), 2))
        .drop("Description")
    )
    print("=== 2. Updated Schema after select / rename / add Revenue / drop Description ===")
    manip_df.printSchema()
    manip_df.show(5)

    # 3. Data Cleaning & Type Conversion
    print("=== 3a. Null Counts per Column ===")
    null_counts = retail_df.select(
        [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in retail_df.columns]
    )
    null_counts.show()

    before_cnt = retail_df.count()
    non_null_df = retail_df.filter(F.col("CustomerID").isNotNull())
    after_null_cnt = non_null_df.count()
    print(f"Rows before dropping null CustomerID: {before_cnt} | After: {after_null_cnt} | Removed: {before_cnt - after_null_cnt}")

    typed_df = (
        non_null_df
        .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss").cast(TimestampType()))
        .withColumn("Quantity", F.col("Quantity").cast(IntegerType()))
        .withColumn("UnitPrice", F.col("UnitPrice").cast(DoubleType()))
        .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    )
    clean_df = typed_df.filter((F.col("Quantity") > 0) & (F.col("UnitPrice") > 0))
    print(f"Rows after removing Quantity<=0 or UnitPrice<=0: {clean_df.count()} (Removed: {after_null_cnt - clean_df.count()})")

    # 4. Conditional Filtering
    print("=== 4a. Quantity > 10 (sample 5) ===")
    clean_df.filter(F.col("Quantity") > 10).show(5, truncate=False)
    print("=== 4b. UnitPrice > 5 (sample 5) ===")
    clean_df.filter(F.col("UnitPrice") > 5).show(5, truncate=False)
    print(f"=== 4c. Country == 'United Kingdom' count: {clean_df.filter(F.col('Country') == 'United Kingdom').count()} ===")
    print(f"=== 4d. Quantity > 5 AND UnitPrice > 2 count: {clean_df.filter((F.col('Quantity') > 5) & (F.col('UnitPrice') > 2)).count()} ===")

    # 5. Aggregations & Grouping
    print("=== 5a. Top 5 Products by Quantity ===")
    clean_df.groupBy("StockCode").agg(F.sum("Quantity").alias("total_qty")).orderBy(F.desc("total_qty")).show(5)

    print("=== 5b. Top 3 Countries by Revenue ===")
    clean_df.groupBy("Country").agg(F.round(F.sum("Revenue"), 2).alias("total_revenue")).orderBy(F.desc("total_revenue")).show(3)

    print("=== 5c. Top 5 Customers by Spending ===")
    clean_df.groupBy("CustomerID").agg(F.round(F.sum("Revenue"), 2).alias("total_spending")).orderBy(F.desc("total_spending")).show(5)

    print("=== 5d. Distinct Invoices & Average Revenue per Invoice ===")
    inv_df = clean_df.groupBy("InvoiceNo").agg(F.sum("Revenue").alias("invoice_rev"))
    inv_df.agg(F.count("*").alias("num_invoices"), F.round(F.avg("invoice_rev"), 2).alias("avg_revenue_per_invoice")).show()

    # 6. Date-based Analysis
    print("=== 6. Monthly Revenue (Chronological) ===")
    monthly_df = (
        clean_df
        .withColumn("Year", F.year("InvoiceDate"))
        .withColumn("Month", F.month("InvoiceDate"))
        .withColumn("Day", F.dayofmonth("InvoiceDate"))
        .groupBy("Year", "Month")
        .agg(F.round(F.sum("Revenue"), 2).alias("monthly_revenue"))
        .orderBy("Year", "Month")
    )
    monthly_df.show()
    print("Highest Revenue Month:")
    monthly_df.orderBy(F.desc("monthly_revenue")).show(1)

    # 7. Duplicate Handling & Sorting
    dup_count = clean_df.count() - clean_df.dropDuplicates().count()
    print(f"=== 7. Duplicate Records Detected: {dup_count} ===")
    dedup_df = clean_df.dropDuplicates().orderBy(F.desc("Revenue"))
    print("Top 5 rows sorted by Revenue DESC:")
    dedup_df.show(5, truncate=False)

    # 8. Join Operations
    cust_summary = dedup_df.groupBy("CustomerID", "Country").agg(
        F.countDistinct("InvoiceNo").alias("num_invoices"),
        F.round(F.sum("Revenue"), 2).alias("customer_revenue"),
    )
    country_summary = dedup_df.groupBy("Country").agg(
        F.round(F.sum("Revenue"), 2).alias("country_revenue"),
        F.countDistinct("CustomerID").alias("country_customers"),
    )
    joined_df = (
        cust_summary.join(country_summary, on="Country", how="inner")
        .withColumn("pct_of_country_rev", F.round(F.col("customer_revenue") / F.col("country_revenue") * 100, 2))
        .orderBy(F.desc("customer_revenue"))
    )
    print("=== 8. Joined Customer & Country Summary ===")
    joined_df.show(truncate=False)

    # 9. Write cleaned DataFrame to Parquet & CSV in HDFS, then read back and verify
    parquet_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/output/cleaned_retail_parquet"
    csv_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/output/cleaned_retail_csv"
    dedup_df.write.mode("overwrite").parquet(parquet_path)
    dedup_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(csv_path)

    verify_df = spark.read.parquet(parquet_path)
    print(f"=== 9. Verified Parquet Reload: count={verify_df.count()} ===")
    verify_df.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()
