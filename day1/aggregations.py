# Aggregation means grouping records and calculating summary values,
# such as total sales, average salary, maximum salary, minimum salary, and employee count.

# 1. What is groupBy()?
# groupBy() is used to group rows based on one or more columns.

# oke values lo unna records ni oka group ga cheydame groupby()

import os, sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (sum,avg,count,min,max)

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("aggregations").master("local[*]").getOrCreate()

data = [
    (101, "Akash", "Hyderabad", 50000),
    (102, "Rahul", "Bangalore", 60000),
    (103, "Ravi", "Hyderabad", 45000),
    (104, "Priya", "Bangalore", 70000),
    (105, "Kiran", "Chennai", 40000),
    (106, "Sita", "Hyderabad", 55000),
]

columns = ["emp_id", "emp_name", "city", "salary"]

df = spark.createDataFrame(data, columns)

df.show()

# Group employees by city

df.groupBy(df.city).count().show()


# 2. What is agg()?
# agg() means aggregation.

# It allows us to perform multiple calculations on grouped data.
# Common aggregation functions:
#     sum() ->total value
#     avg() ->average value
#     count() ->no of records
#     max() ->maximum value
#     min() ->min value

# Example 1: Total salary by city

df.groupBy(df.city).agg(sum(df.salary.alias("total_salary"))).show()

# Example 2: Average salary by city

df.groupBy(df.city).agg(avg(df.salary.alias("average_salary"))).show()


# Example 3: Multiple aggregations


df.groupBy("city").agg(
    sum(df.salary.alias("total_salary")),
    avg(df.salary.alias("avergae_salary")),
    count(df.emp_id.alias("emp_count")),
    max(df.salary.alias("max_salary")),
    min(df.salary.alias("min_salary"))
).show()


# 3. Group by multiple columns

df.groupBy(df.city,df.emp_name).count().show()
# Another business example:
df.groupBy(df.city,df.emp_name).agg(
    sum("salary").alias("total_salary")
).show()

# 4. Aggregation without groupBy

df.agg(
    sum("salary").alias("total_salary"),
    avg(df.salary.alias("avergae_salary")),
    count(df.emp_id.alias("emp_count")),
).show()