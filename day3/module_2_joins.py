# Module 2: Non-Equi Joins in PySpark
# A non-equi join joins two DataFrames using comparison conditions other than equality (=).

# 1. Equi join vs Non-equi join
# Equi join	Non-equi join
# Uses equality	Uses comparison or range conditions
# a.id == b.id	a.salary >= b.min_salary
# Commonly supports hash and sort-merge joins	Often requires different physical strategies
# Matches equal keys	Matches values satisfying a condition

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
# 2. Practical example: Salary range join
# Business requirement: Assign a salary grade to every employee based on their salary range.

salary_result = (
    employees_df.alias("emp")
    .join(
        salary_grades_df.alias("salary"),
        (col("emp.salary") >= col("salary.min_salary"))
        & (col("emp.salary") <= col("salary.max_salary")),
        "left",
    )
    .select(
        col("emp.employee_id"),
        col("emp.employee_name"),
        col("emp.salary"),
        col("salary.grade"),
    )
)

salary_result.show()


# 3. Mixed join: Equality + range condition

# Business requirement: Match each order with the customer's address that
# was valid when the order was placed.

# You need two conditions:
# 1. customer_id must match.
# 2. order_date must fall between effective_from and effective_to.

orders_df = orders_df.withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd"))

address_history_df = (
    address_history_df.withColumn(
        "effective_from", to_date(col("effective_from"), "yyyy-MM-dd")
    )
    .withColumn("effective_to", to_date(col("effective_to"), "yyyy-MM-dd"))
)
order_address = (
    orders_df.alias("ord")
    .join(
        address_history_df.alias("addr"),
        (col("ord.customer_id") == col("addr.customer_id"))
        & (col("ord.order_date") >= col("addr.effective_from"))
        & (col("ord.order_date") <= col("addr.effective_to")),
        "left"
    )
    .select(
        col("ord.order_id"),
        col("ord.customer_id"),
        col("ord.order_date"),
        col("addr.city")
    )
)

order_address.show()

order_address.explain("formatted")