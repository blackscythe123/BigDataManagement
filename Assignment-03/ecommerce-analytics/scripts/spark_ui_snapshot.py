"""Keep a Spark 3.4.1 session alive with Ex3 RDD + DataFrame + SparkSQL jobs for live Spark UI screenshots."""
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType

spark = (
    SparkSession.builder
    .appName("Ex3-GlobalMart-SparkAnalytics")
    .master("local[*]")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("ERROR")

hdfs_path = "hdfs://localhost:9000/user/hadoop_62/assignment3/input/online_retail.csv"

# Job 1-2: RDD operations
raw_rdd = sc.textFile(hdfs_path, minPartitions=2)
header = raw_rdd.first()
data_rdd = raw_rdd.filter(lambda l: l != header and l.strip() != "")
prod_qty = (
    data_rdd.map(lambda l: l.split(","))
    .filter(lambda c: len(c) == 8 and c[6].strip() != "" and int(c[3]) > 0)
    .map(lambda c: (c[1].strip(), int(c[3])))
    .reduceByKey(lambda a, b: a + b)
)
_ = prod_qty.takeOrdered(5, key=lambda kv: -kv[1])

# Job 3-5: DataFrame + SparkSQL + Window function
df = (
    spark.read.option("header", "true").option("inferSchema", "true").csv(hdfs_path)
    .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss").cast(TimestampType()))
    .withColumn("Quantity", F.col("Quantity").cast(IntegerType()))
    .withColumn("UnitPrice", F.col("UnitPrice").cast(DoubleType()))
    .withColumn("Revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
)
sales_df = df.filter(F.col("CustomerID").isNotNull() & (F.col("Quantity") > 0) & (F.col("UnitPrice") > 0))
sales_df.createOrReplaceTempView("sales_view")

spark.sql("SELECT Country, ROUND(SUM(Revenue), 2) AS total_rev FROM sales_view GROUP BY Country ORDER BY total_rev DESC").collect()
spark.sql("""
    WITH c AS (SELECT Country, CustomerID, ROUND(SUM(Revenue), 2) AS spend FROM sales_view GROUP BY Country, CustomerID)
    SELECT Country, CustomerID, spend, RANK() OVER (PARTITION BY Country ORDER BY spend DESC) AS rnk FROM c
""").collect()

print("SPARK_UI_READY", flush=True)
time.sleep(35)
spark.stop()
