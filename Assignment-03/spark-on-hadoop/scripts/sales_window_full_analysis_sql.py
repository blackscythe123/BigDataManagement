from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Sales Window Full Analysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

sales_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs://localhost:9000/myhdfs/InputFiles/CSV_Files/sales.csv")
)
sales_df.createOrReplaceTempView("sales")

print("=== Running Total, LAG, and LEAD per Product ===")
window_df = spark.sql("""
    SELECT
        id,
        product,
        amount,
        SUM(amount) OVER (
            PARTITION BY product
            ORDER BY amount
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_total,
        LAG(amount, 1) OVER (PARTITION BY product ORDER BY amount) AS prev_amount,
        LEAD(amount, 1) OVER (PARTITION BY product ORDER BY amount) AS next_amount
    FROM sales
""")
window_df.show()

output_path = "hdfs://localhost:9000/myhdfs/OutputFiles/sales_window_analysis"
window_df.write.mode("overwrite").option("header", "true").csv(output_path)
print(f"Saved window analysis results to {output_path}")

spark.stop()
