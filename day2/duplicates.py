# distinct() and dropDuplicates() to remove duplicate records from a DataFrame

# 1. distinct()
# Definition: Removes duplicate rows based on all columns in the DataFrame.

from pyspark.sql import SparkSession
import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("duplicates").master("local[*]").getOrCreate()

data = [
    (101, "Akash", "Hyderabad"),
    (102, "Rahul", "Bangalore"),
    (101, "Akash", "Hyderabad"),
    (103, "Ravi", "Chennai"),
    (102, "Rahul", "Bangalore"),
]

column = ["id", "name", "city"]

df = spark.createDataFrame(data, column)
print("Original Data:")
df.show()

print("After distinct:")
df.distinct().show()
spark.stop()

# 2. dropDuplicates()
# Definition: Removes duplicate rows based on all columns or selected columns.
# Example 1: Remove duplicates based on all columns

df.dropDuplicates().show() #This behaves like distinct()
# Example 2: Remove duplicates based on selected columns

df.dropDuplicates(["id"]).show()

clean_df = df.dropDuplicates(["customer_id", "name"])

clean_df.show()
