"""
Experiment 3 - Part 2: Spark RDD Practice
Dataset: online_retail.csv (GlobalMart Inc.)
"""
import csv
import io
import time
from pyspark.sql import SparkSession


def parse_record(line):
    """Parse a CSV line safely (handles quoted commas) into an 8-element tuple."""
    fields = next(csv.reader(io.StringIO(line)))
    if len(fields) != 8:
        return None
    return tuple(f.strip() for f in fields)


def to_valid_sale(row):
    """Convert Quantity/UnitPrice to numeric and validate positive values."""
    if row is None:
        return None
    invoice, stock, desc, qty_s, inv_date, price_s, cust_id, country = row
    if not cust_id:
        return None
    try:
        qty = int(qty_s)
        price = float(price_s)
    except ValueError:
        return None
    if qty <= 0 or price <= 0:
        return None
    return (invoice, stock, desc, qty, inv_date, price, cust_id, country)


def main():
    spark = (
        SparkSession.builder
        .appName("Ex3-Part2-RDDPractice")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    hdfs_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/input/online_retail.csv"
    raw_rdd = sc.textFile(hdfs_path, minPartitions=2)

    # 1. Partition exploration
    print("=== 1. RDD Creation & Partitioning ===")
    print(f"Number of partitions: {raw_rdd.getNumPartitions()}")
    part_sizes = raw_rdd.glom().map(len).collect()
    for i, sz in enumerate(part_sizes):
        print(f"  Partition {i}: {sz} lines")
    print("Partitioning enables parallel execution across cluster cores with balanced load.")

    # 2. Record parsing
    header = raw_rdd.first()
    no_header = raw_rdd.filter(lambda line: line != header and line.strip() != "")
    parsed_rdd = no_header.map(parse_record).filter(lambda r: r is not None)
    print(f"\n=== 2. Parsed RDD Count (excl header): {parsed_rdd.count()} ===")

    # 3. Data cleaning
    print("\n=== 3. Data Cleaning using RDDs ===")
    total_before = parsed_rdd.count()
    missing_cust = parsed_rdd.filter(lambda r: r[6] == "").count()
    non_positive = parsed_rdd.filter(
        lambda r: r[6] != "" and (int(r[3]) <= 0 or float(r[5]) <= 0)
    ).count()
    clean_rdd = parsed_rdd.map(to_valid_sale).filter(lambda r: r is not None)
    total_after = clean_rdd.count()
    print(f"Before cleaning:            {total_before}")
    print(f"Removed missing CustomerID: {missing_cust}")
    print(f"Removed qty/price <= 0:     {non_positive}")
    print(f"After cleaning:             {total_after}")

    # 4. Product-wise quantity analysis (Top 5)
    prod_qty = clean_rdd.map(lambda r: (r[1], r[3])).reduceByKey(lambda a, b: a + b)
    print("\n=== 4. Top 5 Products by Quantity ===")
    for stock, qty in prod_qty.takeOrdered(5, key=lambda kv: -kv[1]):
        print(f"  {stock}: {qty}")

    # 5. Country-wise revenue analysis (Top 3)
    country_rev = (
        clean_rdd.map(lambda r: (r[7], r[3] * r[5]))
        .reduceByKey(lambda a, b: a + b)
        .mapValues(lambda v: round(v, 2))
    )
    print("\n=== 5. Top 3 Countries by Revenue ===")
    for country, rev in country_rev.takeOrdered(3, key=lambda kv: -kv[1]):
        print(f"  {country}: {rev:.2f}")

    # 6. Customer spending analysis (Top 5)
    cust_spend = (
        clean_rdd.map(lambda r: (r[6], r[3] * r[5]))
        .reduceByKey(lambda a, b: a + b)
        .mapValues(lambda v: round(v, 2))
    )
    print("\n=== 6. Top 5 Customers by Spending ===")
    for cid, amt in cust_spend.takeOrdered(5, key=lambda kv: -kv[1]):
        print(f"  {cid}: {amt:.2f}")

    # 7. Grouping and set operations
    print("\n=== 7. Grouping & Set Operations ===")
    by_country_counts = clean_rdd.map(lambda r: (r[7], r[0])).groupByKey().mapValues(len).collect()
    print(f"groupByKey() transaction counts by country: {by_country_counts}")
    distinct_cust = clean_rdd.map(lambda r: r[6]).distinct().collect()
    print(f"Distinct customers ({len(distinct_cust)}): {sorted(distinct_cust)}")
    nov_cust = clean_rdd.filter(lambda r: r[4].startswith("2023-11")).map(lambda r: r[6]).distinct()
    dec_cust = clean_rdd.filter(lambda r: r[4].startswith("2023-12")).map(lambda r: r[6]).distinct()
    print(f"intersection() Nov & Dec customers: {sorted(nov_cust.intersection(dec_cust).collect())}")
    print(f"subtract() Nov-only customers:      {sorted(nov_cust.subtract(dec_cust).collect())}")

    # 8. Persistence comparison & saveAsTextFile
    print("\n=== 8. Persistence (cache) Comparison ===")
    uncached = parsed_rdd.map(to_valid_sale).filter(lambda r: r is not None)
    t0 = time.time()
    _ = uncached.count()
    _ = uncached.map(lambda r: r[3] * r[5]).sum()
    t_no_cache = time.time() - t0

    cached = uncached.cache()
    t1 = time.time()
    _ = cached.count()
    _ = cached.map(lambda r: r[3] * r[5]).sum()
    t_with_cache = time.time() - t1
    print(f"Without cache (2 actions): {t_no_cache:.4f}s")
    print(f"With cache    (2 actions): {t_with_cache:.4f}s")

    out_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/output/rdd_country_revenue"
    country_rev.map(lambda kv: f"{kv[0]}\t{kv[1]:.2f}").coalesce(1).saveAsTextFile(out_path)
    print(f"Saved RDD country revenue output to {out_path}")

    cached.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
