"""
Experiment 3 - Part 1: Spark Transformations and Actions
Dataset: online_retail.csv (GlobalMart Inc.)
"""
import csv
import io
import time
from pyspark.sql import SparkSession


def parse_csv_line(line):
    return next(csv.reader(io.StringIO(line)))


def main():
    spark = (
        SparkSession.builder
        .appName("Ex3-Part1-TransformationsAndActions")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    hdfs_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/input/online_retail.csv"

    # 2. Load data as RDD and separate header
    raw_rdd = sc.textFile(hdfs_path)
    header = raw_rdd.first()
    data_rdd = raw_rdd.filter(lambda line: line != header and line.strip() != "")
    print("=== Header ===")
    print(header)
    print(f"Total raw lines: {raw_rdd.count()} | Data records (excl header): {data_rdd.count()}")

    # 3a. map(): parse each record into a tuple
    parsed_rdd = data_rdd.map(lambda line: tuple(parse_csv_line(line)))
    print("\n=== 3a. map() - First 3 Parsed Tuples ===")
    for row in parsed_rdd.take(3):
        print(row)

    # 3b. flatMap(): split Description field into individual words
    words_rdd = parsed_rdd.flatMap(lambda r: r[2].strip().split())
    print("\n=== 3b. flatMap() - Sample Description Words (15) ===")
    print(words_rdd.take(15))

    # 3c. filter(): Quantity > 0
    positive_qty_rdd = parsed_rdd.filter(lambda r: int(r[3].strip()) > 0)
    print(f"\n=== 3c. filter() - Records with Quantity > 0: {positive_qty_rdd.count()} ===")

    # 3d. distinct(): unique Country values
    countries_rdd = parsed_rdd.map(lambda r: r[7].strip()).distinct()
    print("\n=== 3d. distinct() - Unique Countries ===")
    print(countries_rdd.collect())

    # 3e. union(): combine UK and France subsets
    uk_rdd = parsed_rdd.filter(lambda r: r[7].strip() == "United Kingdom")
    fr_rdd = parsed_rdd.filter(lambda r: r[7].strip() == "France")
    combined_rdd = uk_rdd.union(fr_rdd)
    print(
        f"\n=== 3e. union() - UK={uk_rdd.count()}, France={fr_rdd.count()}, "
        f"Combined={combined_rdd.count()} ==="
    )

    # 4a. Pair RDD: (StockCode, Quantity)
    pair_rdd = positive_qty_rdd.map(lambda r: (r[1].strip(), int(r[3].strip())))
    print("\n=== 4a. Pair RDD (StockCode, Quantity) - Sample (5) ===")
    print(pair_rdd.take(5))

    # 4b. reduceByKey(): total quantity sold per StockCode (top 10)
    t0 = time.time()
    qty_by_product = pair_rdd.reduceByKey(lambda a, b: a + b)
    top10_products = qty_by_product.takeOrdered(10, key=lambda kv: -kv[1])
    t_reduce = time.time() - t0
    print(f"\n=== 4b. reduceByKey() - Top 10 Products by Quantity ({t_reduce:.4f}s) ===")
    for code, qty in top10_products:
        print(f"  {code}: {qty}")

    # 4c. groupByKey(): group quantities by StockCode
    t1 = time.time()
    grouped_rdd = pair_rdd.groupByKey().mapValues(list)
    sample_grouped = grouped_rdd.take(5)
    t_group = time.time() - t1
    print(f"\n=== 4c. groupByKey() - Sample (5) ({t_group:.4f}s) ===")
    for code, vals in sample_grouped:
        print(f"  {code}: {vals[:10]}")

    # 4d. sortByKey(): sort product-wise pair RDD by StockCode
    print("\n=== 4d. sortByKey() - First 10 Sorted by StockCode ===")
    for item in qty_by_product.sortByKey().take(10):
        print(f"  {item}")

    # 4e. mapValues(): double quantities as hypothetical forecast
    doubled_rdd = qty_by_product.mapValues(lambda q: q * 2)
    print("\n=== 4e. mapValues() - Sample (Quantity * 2 Forecast) ===")
    for item in doubled_rdd.take(5):
        print(f"  {item}")

    # 4f. Comparison
    print("\n=== 4f. reduceByKey() vs groupByKey() ===")
    print("reduceByKey() performs map-side combining before shuffling (less network I/O, safer memory).")
    print("groupByKey() shuffles all raw values across the network before grouping (higher I/O & OOM risk).")

    # 5. RDD Actions
    print("\n=== 5. RDD Actions ===")
    print(f"5a. count(): {parsed_rdd.count()}")
    print(f"5b. first(): {parsed_rdd.first()}")
    print("5c. take(5):")
    for r in parsed_rdd.take(5):
        print(f"  {r}")
    print(f"5d. collect() on France subset (count={fr_rdd.count()}): first 2 shown -> {fr_rdd.collect()[:2]}")
    print("    (Note: Avoid collect() on huge RDDs as it pulls all partitions into driver RAM and risks OOM.)")
    total_qty = positive_qty_rdd.map(lambda r: int(r[3].strip())).reduce(lambda a, b: a + b)
    print(f"5e. reduce() - Total positive Quantity sold: {total_qty}")
    top5_expensive = parsed_rdd.takeOrdered(5, key=lambda r: -float(r[5].strip()))
    print("5f. takeOrdered(5) - Top 5 by UnitPrice:")
    for r in top5_expensive:
        print(f"  Invoice={r[0]}, Stock={r[1]}, Desc={r[2]}, Price={r[5]}")

    # 6. Lazy Evaluation demonstration
    print("\n=== 6. Lazy Evaluation Demo ===")
    t_lazy = time.time()
    lazy_rdd = (
        positive_qty_rdd
        .filter(lambda r: float(r[5].strip()) > 3.0)
        .map(lambda r: (r[7].strip(), int(r[3].strip()) * float(r[5].strip())))
        .reduceByKey(lambda a, b: a + b)
    )
    print(f"Transformations defined in {time.time() - t_lazy:.6f}s (NO job executed yet).")
    t_act = time.time()
    res = lazy_rdd.collect()
    print(f"Action collect() triggered execution in {time.time() - t_act:.4f}s -> {[(c, round(v, 2)) for c, v in res]}")

    spark.stop()


if __name__ == "__main__":
    main()
