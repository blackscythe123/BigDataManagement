from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("WordCount").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

lines = spark.read.text("hdfs://localhost:9000/myhdfs/InputFiles/input.txt").rdd.map(lambda r: r[0])

counts = (
    lines.flatMap(lambda line: line.split(" "))
    .map(lambda word: (word, 1))
    .reduceByKey(lambda a, b: a + b)
)

output_path = "hdfs://localhost:9000/myhdfs/OutputFiles/output_wc"
counts.saveAsTextFile(output_path)

print("Word Count job completed. Results are in HDFS at /myhdfs/OutputFiles/output_wc")
for item in counts.collect():
    print(item)

spark.stop()
