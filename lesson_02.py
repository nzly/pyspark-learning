import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.pop("SPARK_HOME", None)

spark = (
    SparkSession.builder
    .appName("PySparkTutorial")
    .master("local[1]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

rows = [
    (1, "Alice", "Engineering", 95000),
    (2, "Bob", "Engineering", 88000),
    (3, "Charlie", "Analytics", 79000),
    (4, "Diana", "Analytics", 91000),
]
columns = ["id", "name", "department", "salary"]

df = spark.createDataFrame(rows, columns)
df.printSchema()
df.show()

filtered_df = (
    df
    .filter(F.col("salary") >= 85000)
    .withColumn("annual_bonus", F.col("salary") * 0.10)
    .withColumn("total_comp", F.col("salary") + F.col("annual_bonus"))
    .select("name", "department", "salary", "annual_bonus", "total_comp")
    .orderBy(F.col("total_comp").desc())
)

filtered_df.show()

spark.stop()
