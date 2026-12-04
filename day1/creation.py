import os ,sys

os.environ["PYSPARK_PYTHON"]= sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] =sys.executable
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    FloatType,
    DoubleType,
    BooleanType,
    StringType,
)

from pyspark.sql import SparkSession

spark = SparkSession.builder\
    .appName("EmployeeData")\
    .getOrCreate()


data =[
    (101,"akash",45000.00),
    (102,"sai",450200.00),
    (103,"vishal",45200.90),
    (104,"abc",450030.77)
]
schema= StructType([
    StructField("emp_id",IntegerType(),False),
    StructField("emp_name",StringType(),True),
    StructField("salary",FloatType(),True)

])
df= spark.createDataFrame(data,schema)
df.show()
df.printSchema()
