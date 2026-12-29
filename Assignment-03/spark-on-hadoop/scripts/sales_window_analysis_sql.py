from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Sales Window Function Analysis").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

sales_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs://localhost:9000/myhdfs/InputFiles/CSV_Files/sales.csv")
)
sales_df.createOrReplaceTempView("sales")

print("=== ROW_NUMBER and RANK per Product ===")
result_df = spark.sql("""
    SELECT
        id,
        product,
        amount,
        ROW_NUMBER() OVER (PARTITION BY product ORDER BY amount DESC) AS row_num,
        RANK() OVER (PARTITION BY product ORDER BY amount DESC) AS rank_num
    FROM sales
""")
result_df.show()

spark.stop()
