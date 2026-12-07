from pyspark.sql import SparkSession
import os, sys
from pyspark.sql.functions import col, to_date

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


# 1. Multiple-column joins (Composite Key Joins)
# composite key join means combining two or more columns to establish a match.

# sometimes one column is not enough to uniquely identify the correct matching record
# orders_df
# +--------+-----------+---------+------+----------+
# |order_id|customer_id|   region|amount|order_date|
# +--------+-----------+---------+------+----------+
# |     101|          1|Hyderabad|  5000|2024-06-15|
# |     102|          2|Bangalore|  3000|2025-03-20|
# |     103|          1|  Chennai|  4000|2025-02-10|
# |     104|          3|Hyderabad|  2500|2024-11-05|
# |     105|          5|     Pune|  7000|2025-07-18|
# |     106|          4|    Delhi|  1500|2025-01-12|
# +--------+-----------+---------+------+----------+
# customers_df
# +-----------+-------------+---------+--------+
# |customer_id|customer_name|   region|  status|
# +-----------+-------------+---------+--------+
# |          1|        Akash|Hyderabad|  Active|
# |          1|        Akash|  Chennai|  Active|
# |          2|        Rahul|Bangalore|  Active|
# |          3|         Ravi|Hyderabad|Inactive|
# |          4|       Suresh|    Delhi|  Active|
# |          6|        Meena|   Mumbai|  Active|
# +-----------+-------------+---------+--------+

result = customers_df.alias("c").join(
    orders_df.alias("o"),
    (col("c.customer_id") == col("o.customer_id"))
    & (col("o.region") == col("c.region")),
    "inner",
)


result.select(
    col("o.order_id"),
    col("o.customer_id"),
    col("o.region"),
    col("c.customer_name"),
    col("o.amount"),
).show()


# Sometimes the source and target datasets have different column names.
# ex:The two DataFrames contain the same employee IDs, but their column names are different.
# First DataFrame: employee_id
# Second DataFrame: emp_id
# Why?
# Because employee_id doesn't exist in employees_lookup_df.
# Similarly, you cannot use on="emp_id" because that column doesn't exist in employees_df.
# So, what is the solution?
# 2. Solution: Use explicit join conditions
# Employees + Employee Lookup

# +-----------+-------------+------+-------------+--------+----------+
# |employee_id|employee_name|salary|department_id|  status| hire_date|
# +-----------+-------------+------+-------------+--------+----------+
# |        101|        Akash| 45000|           10|  Active|2024-01-10|
# |        102|        Rahul| 75000|           20|  Active|2023-05-12|
# |        103|         Ravi|120000|           10|Inactive|2022-08-01|
# |        104|       Suresh| 30000|           30|  Active|2025-02-15|
# |        105|        Meena|160000|           20|  Active|2021-11-20|
# |        106|        Kiran| 50000|           40|  Active|2024-09-03|
# +-----------+-------------+------+-------------+--------+----------+

# +------+---------------+
# |emp_id|department_name|
# +------+---------------+
# |   101|    Engineering|
# |   102|          Sales|
# |   103|    Engineering|
# |   104|        Finance|
# |   105|          Sales|
# |   106|        Support|
# +------+---------------+

result1 = employees_df.alias("emp").join(
    employees_lookup_df.alias("emp_l"),
    col("emp.employee_id") == col("emp_l.emp_id"),
    "inner",
)

result1.show()


# Use aliases and an explicit join condition.

# 3. Complex join conditions using AND / OR
# Sometimes business requirements involve multiple logical conditions.

# +-----------+-------------+------+-------------+--------+----------+
# |employee_id|employee_name|salary|department_id|  status| hire_date|
# +-----------+-------------+------+-------------+--------+----------+
# |        101|        Akash| 45000|           10|  Active|2024-01-10|
# |        102|        Rahul| 75000|           20|  Active|2023-05-12|
# |        103|         Ravi|120000|           10|Inactive|2022-08-01|
# |        104|       Suresh| 30000|           30|  Active|2025-02-15|
# |        105|        Meena|160000|           20|  Active|2021-11-20|
# |        106|        Kiran| 50000|           40|  Active|2024-09-03|
# +-----------+-------------+------+-------------+--------+----------+

# +-------------+---------------+------------+
# |department_id|department_name|is_available|
# +-------------+---------------+------------+
# |           10|    Engineering|        true|
# |           20|          Sales|       false|
# |           30|        Finance|        true|
# |           40|        Support|       false|
# |           50|     Operations|        true|
# +-------------+---------------+------------+


result2 = employees_df.alias("emp").join(
    department_df.alias("dep"),
    (col("emp.department_id") == col("dep.department_id"))
    & (col("emp.status") == "Active")
    | (col("dep.is_available") == True),
    "inner",
)


result2.select(
    col("emp.employee_name"),
    col("emp.salary"),
    col("emp.status"),
    col("emp.hire_date"),
    col("dep.department_name"),
    col("dep.is_available"),
).show()

# 4. Non-Equi Joins means  normal join generally matches records using equality:
# df1.id == df2.id
# A non-equi join uses comparison operators other than equality.
# Operator	Meaning
# >	Greater than
# <	Less than
# >=	Greater than or equal
# <=	Less than or equal
# !=	Not equal

# Example: Employee salary and salary grade

# +-----------+-------------+------+-------------+--------+----------+
# |employee_id|employee_name|salary|department_id|  status| hire_date|
# +-----------+-------------+------+-------------+--------+----------+
# |        101|        Akash| 45000|           10|  Active|2024-01-10|
# |        102|        Rahul| 75000|           20|  Active|2023-05-12|
# |        103|         Ravi|120000|           10|Inactive|2022-08-01|
# |        104|       Suresh| 30000|           30|  Active|2025-02-15|
# |        105|        Meena|160000|           20|  Active|2021-11-20|
# |        106|        Kiran| 50000|           40|  Active|2024-09-03|
# +-----------+-------------+------+-------------+--------+----------+

# +-----+----------+----------+
# |grade|min_salary|max_salary|
# +-----+----------+----------+
# |    C|     20000|     50000|
# |    B|     50001|    100000|
# |    A|    100001|    150000|
# +-----+----------+----------+

result3 = (
    employees_df.alias("emp")
    .join(
        salary_grades_df.alias("salary"),
        (col("emp.salary") >= col("salary.min_salary"))
        & (col("emp.salary") <= col("salary.max_salary")),
        "inner",
    )
    .select(
        col("emp.employee_name"),
        col("emp.salary"),
        col("salary.grade"),
    )
)

result3.show()

# Where do we use this in real projects?
# - Salary band classification.
# - Tax slab calculations.
# - Commission calculations.
# - Product price ranges.
# - Credit score classifications.

# 5. Date range joins Suppose a customer has different address records over time.

# +-----------+---------+--------------+------------+
# |customer_id|     city|effective_from|effective_to|
# +-----------+---------+--------------+------------+
# |          1|Hyderabad|    2024-01-01|  2024-12-31|
# |          1|Bangalore|    2025-01-01|  2025-12-31|
# |          2|Bangalore|    2024-01-01|  2025-12-31|
# |          3|  Chennai|    2024-01-01|  2025-06-30|
# |          4|    Delhi|    2024-01-01|  2025-12-31|
# +-----------+---------+--------------+------------+

# +--------+-----------+---------+------+----------+
# |order_id|customer_id|   region|amount|order_date|
# +--------+-----------+---------+------+----------+
# |     101|          1|Hyderabad|  5000|2024-06-15|
# |     102|          2|Bangalore|  3000|2025-03-20|
# |     103|          1|  Chennai|  4000|2025-02-10|
# |     104|          3|Hyderabad|  2500|2024-11-05|
# |     105|          5|     Pune|  7000|2025-07-18|
# |     106|          4|    Delhi|  1500|2025-01-12|
# +--------+-----------+---------+------+----------+

# Requirement: Find the customer's address applicable on the order date.


result4 = (
    orders_df.alias("ord")
    .join(
        address_history_df.alias("address"),
        (col("ord.customer_id") == col("address.customer_id"))
        & (col("ord.order_date") >= col("address.effective_from"))
        & (col("ord.order_date") <= col("address.effective_to")),
        "left"
    )
    .select(
        col("ord.order_id"),
        col("ord.region"),
        col("ord.amount"),
        col("ord.order_date"),
        col("address.city").alias("customer_city"),
    )
)
result4.show()

# Find unmatched salary records	Employees + Salary Grades
# Employees + Salary Grades
result5 = (
    employees_df.alias("emp")
    .join(
        salary_grades_df.alias("salary"),
        (col("emp.salary") >= col("salary.min_salary"))
        & (col("emp.salary") <= col("salary.max_salary")),
        "left",
    )
    .select(
        col("emp.employee_name"),
        col("emp.salary"),
        col("salary.grade"),
    )
)

result5.show()


result.explain("formatted")