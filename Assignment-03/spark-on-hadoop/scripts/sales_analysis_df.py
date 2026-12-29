from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum, avg, count

spark = SparkSession.builder.appName("Sales Analytics").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

sales_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs://localhost:9000/myhdfs/InputFiles/CSV_Files/sales.csv")
)

print("=== Input Data ===")
sales_df.show()

print("=== Total Sales Amount per Product ===")
total_sales = sales_df.groupBy("product").agg(spark_sum("amount").alias("total_amount"))
total_sales.show()

print("=== Average Sales Amount per Product ===")
avg_sales = sales_df.groupBy("product").agg(avg("amount").alias("avg_amount"))
avg_sales.show()

print("=== Sales Count per Product ===")
count_sales = sales_df.groupBy("product").agg(count("*").alias("sales_count"))
count_sales.show()

spark.stop()
