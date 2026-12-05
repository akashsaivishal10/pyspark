import os, sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col

spark = (
    SparkSession.builder.appName("conditionals_task").master("local[*]").getOrCreate()
)

data = [
    (101, "Akash", 95),
    (102, "Rahul", 75),
    (103, "Ravi", 45),
    (104, "Kiran", 30),
    (105, "Suresh", 85),
]

columns = ["student_id", "student_name", "marks"]

df = spark.createDataFrame(data, columns)


df = df.withColumn("result", when(col("marks") >= 40, "Pass").when(col("marks")<=40,"Fail"))
df.show()

df = df.withColumn(
    "grade",
    when(col("marks") >= 90, "A")
    .when(col("marks") >= 75, "B")
    .when(col("marks") >= 50, "C")
    .otherwise("D"),
)
df.show()

df= df.withColumn(
    "performance",
    when(col("marks") >= 85, "Excellent")
    .when(col("marks") >= 60, "Good")
    .otherwise("Needs Improvement"),
)

df.show()
