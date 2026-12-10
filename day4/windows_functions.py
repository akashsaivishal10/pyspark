from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


spark = SparkSession.builder.appName("WindowFunctions").master("local[*]").getOrCreate()

data = [
    (101, "Akash", "IT", 80000),
    (102, "Rahul", "IT", 60000),
    (103, "Ravi", "IT", 60000),
    (104, "Priya", "HR", 70000),
    (105, "Sneha", "HR", 50000),
    (106, "Amit", "HR", 40000),
    (107, "Kiran", "Finance", 90000),
    (108, "Raj", "Finance", 75000),
]

columns = ["emp_id", "emp_name", "department", "salary"]

df = spark.createDataFrame(data, columns)

# # Normal GROUP BY
# df.groupBy("department").avg("salary").show()

# # Window Function
# window = Window.partitionBy("department")

# df = df.withColumn(
#     "avg_salary",
#     avg("salary").over(window)
# )

# df.show()

window = Window.partitionBy("department").orderBy(col("salary").desc())
# partitionBy() – Divides data into groups, like departments.
# orderBy() – Sorts records inside each group.

# 3. row_number()
# Assigns a unique sequential number to every row within a partition.

df = df.withColumn("row_num", row_number().over(window))
df.show()

# 4. rank()
# Assigns ranks based on ordering. When two rows have the same value, they receive the same rank, and the next rank is skipped.

df.withColumn("salary_rank", row_number().over(window)).show()

# 5. dense_rank()
# Similar to rank(), but it does not skip ranks.

df.withColumn("salary_dense_Rank", dense_rank().over(window)).show()


# Remember:
# - row_number() – Always unique.
# - rank() – Same rank for ties, skips next rank.
# - dense_rank() – Same rank for ties, doesn't skip next rank.

# 6. lag()
# Retrieves a value from the previous row within the window.

# Example: Compare an employee's salary with the previous employee's salary in the same department.

df.withColumn("previous_salary", lag("salary", 1).over(window)).show()

# 7. lead()
# Retrieves a value from the next row within the window.

df.withColumn("next_salary", lead("salary", 1).over(window)).show()

# 8. first() and last()
df.withColumn("first_Salary", first("salary").over(window)).show()

window_full = Window.partitionBy("department").orderBy(col("salary").desc()).rowsBetween(
    Window.unboundedPreceding, Window.unboundedFollowing
)

df.withColumn(
    "last_salary",
    last("salary").over(window_full)
).show()

# 9. sum() over()
# Calculates the cumulative or total sum across a window.

df.withColumn("total_Dept_Salary",sum("salary").over(Window.partitionBy("department"))).show()

# 10. avg() over()
# Calculates the average within a window.
df.withColumn("department_avg_Salary",avg("salary").over(Window.partitionBy("department"))).show()
