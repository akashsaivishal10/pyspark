# join used to combine data from two or more DataFrames using a common column.

import os,sys
from pyspark.sql import SparkSession
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.appName("joins").master("local[*]").getOrCreate()

customers = [
    (101, "Akash", "Hyderabad"),
    (102, "Rahul", "Bangalore"),
    (103, "Ravi", "Chennai"),
    (104, "Kiran", "Mumbai")
]

orders = [
    (1, 101, 5000),
    (2, 102, 3000),
    (3, 105, 7000)
]

customer_columns = ["customer_id", "name", "city"]
order_columns = ["order_id", "customer_id", "amount"]

customer_df= spark.createDataFrame(customers,customer_columns)
orders_df= spark.createDataFrame(orders,order_columns)
# 2. Inner Join
# Definition: Returns only matching records from both DataFrames.
inner_df = customer_df.join(
    orders_df,
    customer_df.customer_id ==orders_df.customer_id,
    "inner"
)

inner_df.show()

# 3. Left Join (Left Outer Join)
# Definition: Returns all records from the left DataFrame and matching records from the right DataFrame. 
# Non-matching right-side values become NULL.

left_df = customer_df.join(
    orders_df,
    customer_df.customer_id == orders_df.customer_id,
    "left"
)

left_df.show()

# 4. Right Join (Right Outer Join)
# Definition: Returns all records from the right DataFrame and matching records from the left DataFrame.

right_df = customer_df.join(
    orders_df,
    customer_df.customer_id == orders_df.customer_id,
    "right"
)

right_df.show()
# 5. Full Outer Join
# Definition: Returns all records from both DataFrames, whether they match or not.
full_df = customer_df.join(
    orders_df,
    customer_df.customer_id == orders_df.customer_id,
    "full"
)

full_df.show()

# Inner = Only matching records.
# Left = Everything from left.
# Right = Everything from right.
# Full = Everything from both.

# 1. Left Semi Join
# A Left Semi Join returns only the matching records from the LEFT DataFrame.

left_semi = customer_df.join(
    orders_df,
    customer_df.customer_id == orders_df.customer_id,
    "left_semi"
)

left_semi.show()

# Suppose you have 10 lakh customers and 5 lakh orders.
# You want to identify customers who have purchased products.
# Left Semi Join is useful because you need only customer records, not order details.
# Remember: Left Semi = Matching rows from Left only.

# 2.LEFT ANTI JOIN returns only those records from the LEFT DataFrame 
# that do NOT have a matching record in the RIGHT DataFrame.

left_anti = customer_df.join(
    orders_df,
    customer_df.customer_id == orders_df.customer_id,
    "left_anti"
)

left_anti.show()

# Real-time use
# Suppose your company has a customer master table and an orders table.
# You want to identify customers who have never purchased anything.
# You can use Left Anti Join.
# Remember: Left Anti = Non-matching rows from Left only.

# 3. Self Join A Self Join means joining a DataFrame with itself.

employees = [
    (1, "Ravi", None),
    (2, "Akash", 1),
    (3, "Rahul", 1),
    (4, "Kiran", 2)
]
emp_columns = ["emp_id", "emp_name", "manager_id"]

emp_df = spark.createDataFrame(employees,emp_columns)

emp = emp_df.alias("emp")
mgr = emp_df.alias("mgr")

self_join_df= emp.join(
    mgr,
    emp.emp_id==mgr.manager_id,
    "left"
)

self_join_df.select(
    emp.emp_name.alias("employee"),
    mgr.emp_name.alias("manager")
).show()

# 4. Cross Join A Cross Join returns every possible combination of rows from two DataFrames.

# It is also called a Cartesian Join.

products = [
    ("Laptop",),
    ("Mobile",)
]

colors = [
    ("Black",),
    ("White",),
    ("Blue",)
]

products_df = spark.createDataFrame(products,["product"])
color_df = spark.createDataFrame(colors,["color"])

cross_df = products_df.crossJoin(color_df)

cross_df.show()