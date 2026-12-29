# Assignment 03 – Apache Spark on Hadoop & E-Commerce Data Analysis

## Environment
- Apache Spark **3.4.1** (`spark-3.4.1-bin-hadoop3`, Scala 2.12.17)
- Apache Hadoop **3.3.6** (HDFS + YARN pseudo-distributed)
- Java: OpenJDK **1.8.0_514**
- Python for PySpark: `/usr/bin/python3` (**Python 3.10.12**)
- Spark UI: `http://localhost:4040`

## Structure

### 1. `spark-on-hadoop/` — Spark on Hadoop Setup Guide
- **Data:** `input.txt`, `sales.csv`, `employees.csv` (uploaded to `/myhdfs/InputFiles/`, `/input/`, `/csv_data/`)
- **Scripts:**
  - `wordcount.py` → HDFS `/myhdfs/OutputFiles/output_wc`
  - `sales_analysis_df.py` — DataFrame API sum, avg, count per product
  - `sales_analysis_sql.py` — SparkSQL sum, avg, highest single sale
  - `sales_window_analysis_sql.py` — `ROW_NUMBER()` and `RANK()` window functions
  - `sales_window_full_analysis_sql.py` — Running total, `LAG()`, `LEAD()`, saved to HDFS `/myhdfs/OutputFiles/sales_window_analysis`

### 2. `ecommerce-analytics/` — Experiment 3: GlobalMart `online_retail.csv`
Dataset: **173 transaction records** (10 cancellations with missing `CustomerID`, 1 invalid negative `UnitPrice` adjustment, **162 valid positive sales records**).

- `scripts/part1_transformations_actions.py` — `map`, `flatMap`, `filter`, `distinct`, `union`, `reduceByKey`, `groupByKey`, `sortByKey`, `mapValues`, RDD actions, lazy evaluation demo
- `scripts/part2_rdd_practice.py` — Partitioning (`getNumPartitions`, `glom`), CSV parsing, cleaning, top products/countries/customers, `groupByKey`, `distinct`, `intersection`, `subtract`, `cache()` benchmark, `saveAsTextFile` to HDFS
- `scripts/part3_dataframes.py` — Schema/null audit, type casting, conditional filtering, aggregations, monthly chronological trend, duplicate check, customer/country join, Parquet + CSV write & reload verification
- `scripts/part4_sparksql.py` — `sales_view` & `returns_view`, overall KPIs, top products/countries/customers, monthly trend, conditional aggregation, CTE above-average spenders, `RANK()`/`ROW_NUMBER()` window ranking, `customer_summary_view`, returns/gross/net revenue, physical plan (`explain()`)

## Key Results (`online_retail.csv`)
- **Gross Sales:** `8988.40` (`United Kingdom`: `8805.38`, `France`: `183.02`)
- **Returns & Adjustments:** `-91.80`
- **Net Sales:** `8896.60`
- **Top Product (Quantity):** `84879` (`64` units)
- **Top Customer (Spending):** `12346` (`8276.88`, `122` invoices, `2684` units)
- **Above-Average Customer (CTE):** `12346` (vs average `1797.68`)

## Proofs (`proofs/`)
- `proofs/spark_ui/` — Live Spark UI (`localhost:4040`): Jobs, Stages, SQL, Executors, Environment
- `proofs/hadoop/` — HDFS Explorer input/output directories with output files opened via "Head the file"
- `proofs/terminal/` — Clean terminal execution outputs for the Spark-on-Hadoop guide and Ex3 Parts 1–4
