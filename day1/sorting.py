# sorting is used to arrange DataFrame records in ascending or
# descending order based on one or more columns.
import os, sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import asc,desc

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("Filtering").master("local[*]").getOrCreate()

data = [
    (101, "Akash", "Hyderabad", 50000),
    (102, "Rahul", "Bangalore", 60000),
    (103, "Ravi", "Chennai", 45000),
    (104, "Kiran", "Hyderabad", 75000),
    (105, "Arjun", "Bangalore", 55000),
]
columns = ["emp_id", "emp_name", "city", "salary"]

df = spark.createDataFrame(data, columns)
df.show()

# orderBy() – Ascending Order Sort employees based on salary from lowest to highest.

df.orderBy(df.salary).show()

# df.orderBy(asc("salary")).show()

# 3. orderBy() – Descending Order
# df.orderBy(desc (df.salary)).show()

# Alternative:

df.orderBy(df.salary.desc()).show()

# 4. sort() Method
# sort() works exactly like orderBy().

df.sort(df.salary).show()   #By default, orderBy() sorts in ascending order.

df.sort(df.salary.desc()).show()

# 5. Sorting Multiple Columns
# Suppose you want to sort employees by city first and salary second.

df.orderBy("city","salary").show()#city asc salary desc
df.orderBy(
    asc("city"),
    desc("salary")
).show()


# 6. Sorting with limit()

df.sort(df.salary.desc()).limit(3).show()