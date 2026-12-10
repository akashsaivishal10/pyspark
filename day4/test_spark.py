import os,sys
from pyspark.sql import SparkSession
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder \
    .appName("TestSpark") \
    .master("local[*]") \
    .getOrCreate()

data = [
    ("Akash", "IT", 80000),
    ("Rahul", "IT", 60000),
    ("Priya", "HR", 70000)
]

columns = ["name", "department", "salary"]

df = spark.createDataFrame(data, columns)

print("Original Data:")
df.show()

print("Group By:")
df.groupBy("department").avg("salary").show()

spark.stop()
