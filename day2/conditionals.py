from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col

import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("duplicates").master("local[*]").getOrCreate()

data = [
    (101, "Akash", 50000),
    (102, "Rahul", 30000),
    (103, "Ravi", 70000),
    (104, "Kiran", 20000),
]

columns = ["emp_id", "emp_name", "salary"]

df = spark.createDataFrame(data, columns)


# PySpark Conditional Operations – when() and otherwise()
# In PySpark, when() and otherwise() are used to implement conditional logic,
# similar to SQL CASE WHEN and Python if-else.


# 1. when() – Single condition

df1 = df.withColumn("status", when(col("salary") >= 50000, "High Salary"))

# df1.show()
# 2. otherwise() – Default condition
# otherwise() specifies what value to return when the when() condition is false.

df1 = df.withColumn(
    "salary", when(col("salary") >= 50000, "High Salary").otherwise("Low Salary")
)

df1.show()


# 3. Multiple conditions – when() with otherwise()
# We can chain multiple when() conditions.

df1 = df.withColumn(
    "salary_category",
    when(col("salary") >= 50000, "High Salary")
    .when(col("salary") >= 40000, "Medium Salary")
    .when(
        col("salary") >= 20000,
        "Low Salary",
    )
    .otherwise("No Salary"),
)

df1.show()


# real time example :

data1 = [
    (101, "Akash", "Verified"),
    (102, "Rahul", "Pending"),
    (103, "Ravi", "Rejected"),
    (104, "Kiran", "Verified"),
]

columns1 = ["owner_id", "owner_name", "kyc_status"]

df2 = spark.createDataFrame(data1, columns1)


df2= df2.withColumn(
    "e-kyc_status",
    when(col("kyc_status") == "Verified", "Completed")
    .when(col("kyc_status") == "Pending", "In Progress")
    .when(col("kyc_status") == "Rejected", "Action Required")
    .otherwise("Unkown"),
)

df2.show()
