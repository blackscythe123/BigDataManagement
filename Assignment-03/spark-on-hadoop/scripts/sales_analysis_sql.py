from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Sales SparkSQL").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

sales_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs://localhost:9000/myhdfs/InputFiles/CSV_Files/sales.csv")
)
sales_df.createOrReplaceTempView("sales")

print("=== Total Sales per Product (SparkSQL) ===")
spark.sql("""
    SELECT product, SUM(amount) AS total_amount
    FROM sales
    GROUP BY product
""").show()

print("=== Average Sale Amount per Product (SparkSQL) ===")
spark.sql("""
    SELECT product, AVG(amount) AS avg_amount
    FROM sales
    GROUP BY product
""").show()

print("=== Highest Single Sale (SparkSQL) ===")
spark.sql("""
    SELECT *
    FROM sales
    ORDER BY amount DESC
    LIMIT 1
""").show()

spark.stop()
