# Filtering in PySpark is used to select only the rows that satisfy a particular condition.

import os, sys
from pyspark.sql import SparkSession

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
# 2. filter() method
# Example 1: Salary greater than 50,000
df.filter(df.salary > 50000).show()
# Example 2: Filter by city

df.filter(df.city == "Hyderabad").show()

# 3. where() method
# where() is an alternative to filter().


df.where(df.city == "Hyderabad").show()
# 4. Multiple filtering conditions
# Example 1: AND condition
df.filter((df.city == "Hyderabad") & (df.salary > 45000)).show()

# Example 2: OR condition

df.filter((df.city == "Hyderabad") | (df.city == "Bangalore")).show
# Example 3: NOT condition Employees who are NOT from Hyderabad.

df.filter(~(df.city=="Hyderabad")).show()

# 5. Filtering using SQL expressions

df.filter("salary>50000").show()

df.where("city='Hyderabad'").show()

df.filter("salary>50000 and city='Hyderabad'").show()

# Salary between 40K and 60K

df.filter(df.salary.between(40000,60000))

# City in selected values

df.filter(df.city.isin("Chennai","Hyderabad")).show()

# Employee name starts with A

df.filter(df.emp_name.startswith("A")).show()
# Employee name contains ak

df.filter(df.emp_name.contains("Ak")).show()

# City is not null

df.filter(df.city.isNotNull()).show()

# City is null
df.filter(df.city.isNull()).show()