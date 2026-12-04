import os
import sys

# Configure Python for Spark workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
from pyspark.sql import SparkSession

spark = (SparkSession.builder\
    .appName("DistributedCount")\
    .master("local[*]")\
    .getOrCreate())

data =[
    (101, "Akash", 5000),
    (102, "Rahul", 3000),
    (103, "Sai", 7000),
    (104, "Kiran", 2000),
    (105, "Ravi", 4000),
    (106, "Anil", 6000)
]

columns = ["order_id","customrt_name","amount"]

df = spark.createDataFrame(data,columns)
print("Number of partitions:", df.rdd.getNumPartitions())
total_orders = df.count()
print("Total orders:", total_orders)

df.show()
spark.stop()



