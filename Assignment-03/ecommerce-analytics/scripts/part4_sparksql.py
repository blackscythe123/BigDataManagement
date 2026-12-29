"""
Experiment 3 - Part 4: Business Analysis using SparkSQL
Dataset: online_retail.csv (GlobalMart Inc.)
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType


def main():
    spark = (
        SparkSession.builder
        .appName("Ex3-Part4-SparkSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    hdfs_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/input/online_retail.csv"
    raw_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(hdfs_path)
        .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss").cast(TimestampType()))
        .withColumn("Quantity", F.col("Quantity").cast(IntegerType()))
        .withColumn("UnitPrice", F.col("UnitPrice").cast(DoubleType()))
        .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    )

    # Preserve both views as specified in PDF p.15
    sales_df = raw_df.filter(
        F.col("CustomerID").isNotNull() & (F.col("Quantity") > 0) & (F.col("UnitPrice") > 0)
    )
    returns_df = raw_df.filter(
        (F.col("Quantity") < 0) | (F.col("UnitPrice") < 0) | F.col("InvoiceNo").startswith("C")
    )
    sales_df.createOrReplaceTempView("sales_view")
    returns_df.createOrReplaceTempView("returns_view")

    # 1. Verify sales_view
    print("=== 1. sales_view Verification (first 5 rows) ===")
    spark.sql("SELECT * FROM sales_view LIMIT 5").show(truncate=False)

    # 2. Q1 - Overall Performance
    print("=== 2. Q1 - Overall Performance ===")
    spark.sql("""
        SELECT
            ROUND(SUM(Revenue), 2) AS total_revenue,
            COUNT(DISTINCT InvoiceNo) AS total_invoices,
            SUM(Quantity) AS total_quantity_sold,
            ROUND(SUM(Revenue) / COUNT(DISTINCT InvoiceNo), 2) AS avg_order_value
        FROM sales_view
    """).show()

    # 3. Q2 - Top 5 Products
    print("=== 3. Q2 - Top 5 Products by Quantity ===")
    spark.sql("""
        SELECT StockCode, FIRST(Description) AS Description, SUM(Quantity) AS total_quantity
        FROM sales_view
        GROUP BY StockCode
        ORDER BY total_quantity DESC
        LIMIT 5
    """).show(truncate=False)

    # 4. Q3 - Top 3 Countries by Revenue
    print("=== 4. Q3 - Top 3 Countries by Revenue ===")
    spark.sql("""
        SELECT Country, ROUND(SUM(Revenue), 2) AS total_revenue
        FROM sales_view
        GROUP BY Country
        ORDER BY total_revenue DESC
        LIMIT 3
    """).show()

    # 5. Q4 - Top 5 Customers
    print("=== 5. Q4 - Top 5 Customers by Spending ===")
    spark.sql("""
        SELECT CustomerID, ROUND(SUM(Revenue), 2) AS total_spending
        FROM sales_view
        GROUP BY CustomerID
        ORDER BY total_spending DESC
        LIMIT 5
    """).show()

    # 6. Q5 - Monthly Sales Trend
    print("=== 6. Q5 - Monthly Sales Trend ===")
    spark.sql("""
        SELECT
            YEAR(InvoiceDate) AS year,
            MONTH(InvoiceDate) AS month,
            ROUND(SUM(Revenue), 2) AS monthly_revenue
        FROM sales_view
        GROUP BY YEAR(InvoiceDate), MONTH(InvoiceDate)
        ORDER BY year, month
    """).show()

    # 7. Q6 - Country Revenue & Distinct Customers
    print("=== 7. Q6 - Country Revenue & Distinct Customers ===")
    spark.sql("""
        SELECT
            Country,
            ROUND(SUM(Revenue), 2) AS total_revenue,
            COUNT(DISTINCT CustomerID) AS distinct_customers
        FROM sales_view
        GROUP BY Country
        ORDER BY total_revenue DESC
    """).show()

    # 8. Q7 - CTE: Customers Spending Above Average
    print("=== 8. Q7 - Customers Spending Above Average (CTE) ===")
    spark.sql("""
        WITH cust_totals AS (
            SELECT CustomerID, ROUND(SUM(Revenue), 2) AS total_spending
            FROM sales_view
            GROUP BY CustomerID
        ),
        avg_spend AS (
            SELECT ROUND(AVG(total_spending), 2) AS avg_customer_spending
            FROM cust_totals
        )
        SELECT c.CustomerID, c.total_spending, a.avg_customer_spending
        FROM cust_totals c
        CROSS JOIN avg_spend a
        WHERE c.total_spending > a.avg_customer_spending
        ORDER BY c.total_spending DESC
    """).show()

    # 9. Q8 - Window Functions: Rank Customers within Each Country
    print("=== 9. Q8 - Top 3 Customers per Country (RANK & ROW_NUMBER) ===")
    rank_df = spark.sql("""
        WITH cust_country AS (
            SELECT Country, CustomerID, ROUND(SUM(Revenue), 2) AS total_spending
            FROM sales_view
            GROUP BY Country, CustomerID
        ),
        ranked AS (
            SELECT
                Country,
                CustomerID,
                total_spending,
                ROW_NUMBER() OVER (PARTITION BY Country ORDER BY total_spending DESC) AS row_num,
                RANK() OVER (PARTITION BY Country ORDER BY total_spending DESC) AS rank_num
            FROM cust_country
        )
        SELECT Country, CustomerID, total_spending, row_num, rank_num
        FROM ranked
        WHERE rank_num <= 3
        ORDER BY Country, rank_num
    """)
    rank_df.show()

    # Save top-ranked SQL output to HDFS for Explorer proof
    sql_out = "hdfs://localhost:9000/user/hadoop_62/assignment3/output/sql_country_customer_rank"
    rank_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(sql_out)

    # 10. Q9 - Second Temporary View: customer_summary_view + 2 Queries
    print("=== 10. Q9 - customer_summary_view Queries ===")
    cust_summary = spark.sql("""
        SELECT
            CustomerID,
            Country,
            COUNT(DISTINCT InvoiceNo) AS num_invoices,
            SUM(Quantity) AS total_units,
            ROUND(SUM(Revenue), 2) AS total_spending
        FROM sales_view
        GROUP BY CustomerID, Country
    """)
    cust_summary.createOrReplaceTempView("customer_summary_view")
    print("Query A - Full Customer Summary:")
    spark.sql("SELECT * FROM customer_summary_view ORDER BY total_spending DESC").show()
    print("Query B - Average Spending per Customer by Country:")
    spark.sql("""
        SELECT Country, COUNT(*) AS customers, ROUND(AVG(total_spending), 2) AS avg_spending
        FROM customer_summary_view
        GROUP BY Country
    """).show()

    # Bonus: Returns & Cancellations Analysis (gross vs returns vs net)
    print("=== Bonus - Returns & Net Revenue Analysis ===")
    spark.sql("SELECT * FROM returns_view").show(truncate=False)
    gross = spark.sql("SELECT ROUND(SUM(Revenue), 2) AS gross_sales FROM sales_view").collect()[0][0]
    ret = spark.sql("SELECT ROUND(SUM(Revenue), 2) AS returns_value FROM returns_view").collect()[0][0]
    print(f"Gross Sales: {gross:.2f} | Returns/Adjustments: {ret:.2f} | Net Sales: {gross + ret:.2f}")

    # Execution plan comparison (DataFrame vs SparkSQL)
    print("=== Execution Plan (SparkSQL Country Revenue) ===")
    spark.sql("SELECT Country, ROUND(SUM(Revenue), 2) FROM sales_view GROUP BY Country").explain()

    spark.stop()


if __name__ == "__main__":
    main()
