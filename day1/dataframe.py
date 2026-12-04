import os
import sys

# Configure Python for Spark workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

print("Python executable:", sys.executable)

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType
)

spark = (
    SparkSession.builder
    .appName("CreatingDataFrames")
    .master("local[*]")
    .getOrCreate()
)

data = [
    (101, "Akash", "Hyderabad", 50000),
    (102, "Rahul", "Bangalore", 60000),
    (103, "Ravi", "Chennai", 45000),
]

columns = ["customer_id", "customer_name", "city", "salary"]

# df = spark.createDataFrame(data, columns)


schema =StructType([
    StructField("customer_id",IntegerType(),False),
    StructField("customer_name",StringType(),True),
    StructField("city",StringType(),True),
    StructField("salary",IntegerType(),True)
])
df = spark.createDataFrame(data, schema)

df.show()
df.printSchema()

spark.stop()