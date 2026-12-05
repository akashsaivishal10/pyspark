from pyspark.sql import SparkSession
from pyspark.sql.functions import col

import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("duplicates").master("local[*]").getOrCreate()

data = [
    (101, "Akash", "Hyderabad", 50000),
    (102, "Rahul", None, 60000),
    (103, None, "Chennai", None),
    (104, "Ravi", "Bangalore", 45000),
    (105, "John", None, None)
]

columns = ["id", "name", "city", "salary"]

df = spark.createDataFrame(data, columns)

df.show()
# isNull() – Identify NULL values
# Check whether a column contains NULL values.
# Example 1: Find records where city is NULL.
df.filter(df.city.isNull()).show()
# Example 2: Find records where salary is NULL.
df.filter(df.salary.isNull()).show()
# Example 3: Find records where salary is NOT NULL.
df.filter(df.salary.isNotNull()).show()

# alternate 
# df.filter(col("city").isNull()).show()

# isNull() means oka column lo null values ni unna records ni identify cheyadam
# isNotNull() means null kani records ni identify cheydam

# fillna() – Replace NULL values
# Example 1: Replace all NULL values with 0.
df.fillna(0).show()

# Example 2: Replace NULL values in a specific column.
df.fillna(0,subset=["salary"]).show()
# Example 3: Replace NULL values in multiple columns.

df.fillna(
    {
        "name":"Unknown",
        "salary":0,
        "city" :"Not available"
    }
).show()

# fillNa() -> means   null places manaki kavalsina names ni place cheydam

# dropna() – Remove NULL records Purpose: Remove rows containing NULL values.

# Example 1: Drop rows containing at least one NULL value.

df.dropna().show() #dropna() means NULL values  unna rows ni DataFrame nundi remove cheyadam

# how="any"	Drop row if any selected column is NULL (default)
#  oka column lo NULL unna row ni remove chesthundhi
#  how="all"	Drop row only if all selected columns are NULL
df.dropna(how="all").show()
#  anni  selected columns NULL unnappude row ni remove chesthundhi.
#  subset	Check only specified columns
#  subset → manam select chesina columns mathrame check chesthindhi.
df.dropna(subset=["salary"]).show()