# conversion functions are used to change a column from one data type or format to another.

# cast()
# to_date()
# to_timestamp()
# 1. cast() Converts a column from one data type to another.
# df.withColumn("new_column", col("old_column").cast("data_type"))

# Data type	Meaning
# IntegerType	Integer numbers
# LongType	Large integer numbers
# DoubleType	Decimal numbers
# StringType	Text
# DateType	Date
# TimestampType	Date and time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, to_timestamp

import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("conversions").master("local[*]").getOrCreate()

data = [("101", "50000"), ("102", "60000"), ("103", "45000")]

columns = ["customer_id", "salary"]

df = spark.createDataFrame(data, columns)

df.printSchema()

# root
#  |-- customer_id: string (nullable = true)
#  |-- salary: string (nullable = true)


df = df.withColumn("customer_id", col("customer_id").cast("int"))
df.printSchema()
# root
#  |-- customer_id: integer (nullable = true)
#  |-- salary: string (nullable = true)

df = df.withColumn("salary", col("salary").cast("double"))
df.printSchema()
# root
#  |-- customer_id: integer (nullable = true)
#  |-- salary: double (nullable = true)
# Real-time use case: When ingesting data from CSV or APIs, numeric values often arrive as strings.
# We convert them into appropriate data types before performing calculations.

# 2. to_date() Converts a string or timestamp column into a DateType column.
# to_date(col("column_name"), "date_format")

data1 = [("Akash", "2026-12-05"), ("Rahul", "2026-11-20"), ("Ravi", "2026-10-15")]

columns1 = ["name", "joining_date"]

df = spark.createDataFrame(data1, columns1)
df.printSchema()

# root
#  |-- name: string (nullable = true)
#  |-- joining_date: string (nullable = true)

df = df.withColumn("joining_date", to_date(col("joining_date"), "yyyy-MM-dd"))
df.printSchema()

# root
#  |-- name: string (nullable = true)
#  |-- joining_date: date (nullable = true)

# Different date formats:
# Input	Format
# 2026-12-05	yyyy-MM-dd
# 05-12-2026	dd-MM-yyyy
# 12/05/2026	MM/dd/yyyy
# 05/Dec/2026	dd/MMM/yyyy
# Real-time use case: Converting source-system date strings
# into proper date columns for filtering, reporting and date-based aggregations.

# 3. to_timestamp()
# Purpose: Converts a string column into a TimestampType column containing date and time.

to_timestamp(col("column_name"), "format")

data2 = [
    ("Akash", "2026-12-05 10:30:45"),
    ("Rahul", "2026-12-05 11:45:30"),
    ("Ravi", "2026-12-06 09:15:20"),
]

columns2 = ["name", "login_time"]

df = spark.createDataFrame(data2, columns2)

df = df.withColumn("login_time", to_timestamp(col("login_time"), "yyyy-MM-dd HH:mm:ss"))
df.printSchema()


data3 = [
    ("101", "Akash", "50000", "05-12-2026", "2026-12-05 10:30:00"),
    ("102", "Rahul", "60000", "20-11-2026", "2026-11-20 11:45:00"),
    ("103", "Ravi", "45000", "15-10-2026", "2026-10-15 09:15:00"),
]

columns3 = ["customer_id", "customer_name", "salary", "joining_date", "created_at"]

df = spark.createDataFrame(data3, columns3)

# Q1. Convert customer_id into IntegerType.
# Q2. Convert salary into DoubleType.
# Q3. Convert joining_date into DateType using dd-MM-yyyy.
# Q4. Convert created_at into TimestampType.
# Q5. Print the final schema and display all records.

df.printSchema()

# root
#  |-- customer_id: string (nullable = true)
#  |-- customer_name: string (nullable = true)
#  |-- salary: string (nullable = true)
#  |-- joining_date: string (nullable = true)
#  |-- created_at: string (nullable = true)

df = df.withColumn("customer_id", col("customer_id").cast("int"))
df = df.withColumn("salary", col("salary").cast("double"))
df = df.withColumn("joining_date", to_date(col("joining_date"), "dd-MM-yyyy"))
df = df.withColumn("created_at", to_timestamp(col("created_at"), "yyyy-MM-dd HH:mm:ss"))
df.printSchema()
df.show(truncate=False)
