# PySpark Column Operations – withColumn(), withColumnRenamed(), drop()

# 1. withColumn()
# Purpose: Add a new column or modify an existing column in a DataFrame.

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("duplicates").master("local[*]").getOrCreate()

data = [
    (101, "Akash", 50000),
    (102, "Rahul", 60000),
    (103, "Ravi", 45000)
]

columns = ["id", "name", "salary"]


df = spark.createDataFrame(data,columns)

df = df.withColumn("bonous" ,col("salary")*0.10)

df.show()

# Example 2: Modify an existing column

df = df.withColumn("salary",col("salary")+5000)

df.show()

# 2. withColumnRenamed()
# Purpose: Rename an existing column without changing its data.

df.withColumnRenamed("name","customer_name").show()

# Rename multiple columns

df =(df.withColumnRenamed("salary","monthly_salary").withColumnRenamed("id","customer_id"))

df.show()

# 3. drop()
# Purpose: Remove one or more columns from a DataFrame.
# Example 1: Drop a single column

df = df.drop("bonous")

df.show()

# Example 2: Drop multiple columns

df = df.drop("customer_id","monthly_salary")
df.show()


# silver_df = (
#     df
#     .withColumnRenamed("name", "customer_name")
#     .withColumn("annual_salary", col("salary") * 12)
#     .drop("age")
# )

# silver_df.show()