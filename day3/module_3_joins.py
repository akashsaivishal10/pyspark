# result = employees_df.join(
#     departments_df,
#     "department_id",
#     "inner"
# )
# wrote only one join statement. But internally, Spark must decide:
# Should it move data across executors?
# Should it broadcast a small DataFrame?
# Should it sort the records?
# Should it build a hash table?
# Which join strategy will use fewer resources?

# This decision is called Physical Join Strategy Selection.

# 1. Understand Spark join execution
# Let's consider a real-world scenario.

# You have two datasets:
# Dataset	Number of records
# Employees	10 million
# Departments	50

# You want to join them using department_id.

# Spark does not simply execute the join directly. It goes through query optimization and physical planning.

# The three major strategies we will focus on are:
# 1. Broadcast Hash Join
# 2. Sort Merge Join
# 3. Shuffle Hash Join

# 2. Broadcast Hash Join (BHJ)
# Best suited to small + large datasets
# What is it?
# Suppose:
# - Employees = 10 million records.
# - Departments = 50 records.
# The departments DataFrame is very small compared to employees.

# Instead of shuffling both datasets, Spark can send a copy of the small departments dataset to every executor.

# Each executor builds a hash table from departments and matches its local employee records against it.


# How does it work?
# 1. Driver identifies the small DataFrame.
# 2. Driver broadcasts the small DataFrame to executors.
# 3. Each executor builds a hash table.
# 4. Each executor processes its local employee partition.
# 5. Matching records are returned.


from pyspark.sql import SparkSession
import os, sys
from pyspark.sql.functions import broadcast

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder.appName("AdvancedJoinsPractice")
    .master("local[*]")
    .getOrCreate()
)


path = "data/advanced_joins_files/"

orders_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "orders.csv")
)

salary_grades_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "salary_grades.csv")
)

employees_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "employees.csv")
)
employees_lookup_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "employee_lookup.csv")
)
department_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "departments.csv")
)
customers_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "customers.csv")
)
address_history_df = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(path + "address_history.csv")
)


orders_df.show()
salary_grades_df.show()
employees_df.show()
department_df.show()
customers_df.show()
address_history_df.show()
employees_lookup_df.show()


result = employees_df.alias("emp").join(
    broadcast(department_df), on="department_id", how="inner"
)


result.show()

# 3. Sort Merge Join (SMJ)
# Common for large + large datasets
# What is it?
# Suppose:
# - Employees = 10 million records.
# - Departments = 2 million records.
# Both datasets are large.

# Broadcasting one side may not be appropriate.

# How does it work?
# There are three important stages.

# Stage 1: Shuffle

# Spark redistributes both DataFrames based on the join key.

# For example, records with the same department_id must reach the same partition.

# Stage 2: Sort

# Spark sorts records in each partition by department_id.

# Stage 3: Merge

# Spark reads the sorted records and matches equal keys.

result = employees_df.join(
    department_df,
    on="department_id",
    how="inner"
)

result.show()

result.explain("formatted")