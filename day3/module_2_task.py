from pyspark.sql import SparkSession
import os, sys
from pyspark.sql.functions import col, to_date, to_timestamp

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder.appName("AdvancedJoinsPractice")
    .master("local[*]")
    .getOrCreate()
)
transactions_data = [
    (1, "2025-06-10 10:30:00"),
    (2, "2025-06-10 15:30:00"),
    (3, "2025-06-10 20:00:00"),
]

promotions_data = [
    (501, "2025-06-10 09:00:00", "2025-06-10 12:00:00"),
    (502, "2025-06-10 14:00:00", "2025-06-10 17:00:00"),
]

transactions_df = spark.createDataFrame(
    transactions_data, ["transaction_id", "transaction_time"]
)

promotions_df = spark.createDataFrame(
    promotions_data, ["promotion_id", "start_time", "end_time"]
)


transactions_df = transactions_df.withColumn(
    "transaction_time", to_timestamp("transaction_time")
)

promotions_df = promotions_df.withColumn(
    "start_time", to_timestamp("start_time")
).withColumn("end_time", to_timestamp("end_time"))

promotion_result = (
    transactions_df.alias("t")
    .join(
        promotions_df.alias("p"),
        (col("t.transaction_time") >= col("p.start_time"))
        & (col("t.transaction_time") <= col("p.end_time")),
        "left",
    )
    .select(col("t.transaction_id"), col("t.transaction_time"), col("p.promotion_id"))
)


promotion_result.show()
promotion_result.explain("formatted")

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


# Assignment 1 — Salary range join
# Join employees with salary grades. Identify employees without a matching grade.

result = (
    employees_df.alias("emp")
    .join(
        salary_grades_df.alias("grade"),
        (col("emp.salary") >= col("grade.min_salary"))
        & (col("emp.salary") <= col("grade.max_salary")),
        "left",
    )
    .select(col("emp.employee_name"), col("emp.salary"), col("grade.grade"))
    .filter(col("grade.grade").isNull())
)

result.show()

# Assignment 2 — SCD Type 2 lookup
# Join orders with address history using customer ID and effective date range.
# Preserve orders without matching addresses.

orders_df = orders_df.withColumn("order_date",to_date(col("order_date"),"yyyy-MM-dd"))
address_history_df = address_history_df.withColumn("effective_from",to_date(col("effective_from"),"yyyy-MM-dd"))
address_history_df = address_history_df.withColumn("effective_to",to_date(col("effective_to"),"yyyy-MM-dd"))



result1 = orders_df.alias("ord").join(
    address_history_df.alias("add"),
    (col("ord.customer_id")==col("add.customer_id"))&
    (col("ord.order_date")>=col("add.effective_from"))&
    (col("ord.order_date")<=col("add.effective_to")),
    "left"
).select(
    col("ord.order_id"),
    col("ord.customer_id"),
    col("ord.amount"),
    col("ord.order_date"),
    col("add.city").alias("customer_city")
)

result1.show()