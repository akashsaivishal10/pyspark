import os, sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


spark = SparkSession.builder.appName("selectedColumns").getOrCreate()

data = [
    (981, "rahul", "IT", 98000),
    (9181, "kamesh", "IT", 980000),
    (8911, "akash", "IT", 45000),
]

columns = ["emp_id", "emp_name", "emp_dept", "emp_salary"]
# normal dataframe
df = spark.createDataFrame(data, columns)
# df.show()

# select() – Select specific columns
# select() retrieves the columns you need from a DataFrame.

# Example 1: Select one column
emp_name = df.select("emp_name").show()
# Example 2: Select multiple columns
columns = df.select("emp_id", "emp_name", "emp_dept").show()

# Example 3: Rename a column using alias
new_alias_columns = df.select(
    col("emp_id").alias("employee_id"), col("emp_name").alias("employee_name")
).show()

# Example 4: Perform calculations

df.select(
    "emp_name", "emp_salary", (col("emp_salary") * 0.5).alias("annual_salary")
).show()


# selectExpr() – Select columns using SQL expressions
# selectExpr() allows you to write SQL-style expressions directly inside PySpark.

# df.selectExpr("SQL expression")

# Example 1: Select columns
df.selectExpr("emp_id", "emp_name", "emp_dept", "emp_salary").show()

# Example 2: Rename columns

df.selectExpr(
    "emp_id as id", "emp_name as name", "emp_salary as salary", "emp_dept as dept"
).show()

# Example 3: Calculate annual salary
df.selectExpr("emp_name", "emp_salary", "emp_salary * 0.5 as salary").show()

# Example 4: CASE WHEN condition
df.selectExpr(
    "emp_name",
    "emp_salary",
    """
    case 
        when emp_salary>=50000 then 'high'
        else 'low'
    end as salary_category
    """,
).show()

# col() – Reference a DataFrame column
# col() is a PySpark function used to refer to a column by its name.

# Example 1: Select using col()
df.select(col("emp_id"), col("emp_name")).show()

# Example 2: Filter using col()
df.select(col("emp_salary") > 45000).show()

# Example 3: Multiple conditions
df.select((col("emp_dept") == "IT") & (col("emp_salary") > 45000)).show()


# Example 4: Create calculated columns

df.select(col("emp_name"), (col("emp_salary" )+ 5000).alias("salary")).show()
