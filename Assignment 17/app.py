from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("Sales Data Analysis") \
    .getOrCreate()

# Read the CSV file
df = spark.read.csv("sales.csv", header=True, inferSchema=True)

print("\nOriginal Sales Data:")
df.show()

# Sort products by sales in descending order
sorted_df = df.orderBy(col("sales").desc())

print("\nProducts Sorted by Sales (Descending):")
sorted_df.show()

# Display top 3 products with highest sales
print("\nTop 3 Products with Highest Sales:")
sorted_df.show(3)

# Filter products with sales greater than 80,000
filtered_df = df.filter(col("sales") > 80000)

print("\nProducts with Sales Greater Than 80,000:")
filtered_df.show()

# Save filtered results as CSV
filtered_df.coalesce(1).write.mode("overwrite").option("header", True).csv("output")

print("\nFiltered data saved successfully in the 'output' folder.")

spark.stop()
