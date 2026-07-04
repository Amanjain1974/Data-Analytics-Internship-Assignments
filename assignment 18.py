from pyspark.sql import SparkSession


spark = SparkSession.builder \
    .appName("PySpark DataFrame Partition Project") \
    .getOrCreate()

df = spark.range(0, 5000000)

print("Total number of records:", df.count())


print("Initial number of partitions:", df.rdd.getNumPartitions())


df_repartitioned = df.repartition(12)
print("Partitions after repartition(12):",
      df_repartitioned.rdd.getNumPartitions())


df_coalesced = df_repartitioned.coalesce(3)
print("Partitions after coalesce(3):",
      df_coalesced.rdd.getNumPartitions())

spark.stop()
