import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Set environment variables for PySpark to use the current Python executable and remove SPARK_HOME if set
# This ensures that PySpark uses the correct Python interpreter and avoids conflicts with any existing Spark installation
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.pop("SPARK_HOME", None)

# Create a SparkSession to work with PySpark DataFrames
spark = (
    SparkSession.builder
    .appName("PySparkTutorial")
    .master("local[1]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Define the data for the DataFrame as a list of tuples and specify the column names
rows = [
    (1, "Alice", "Engineering", 95000),
    (2, "Bob", "Engineering", 88000),
    (3, "Charlie", "Analytics", 79000),
    (4, "Diana", "Analytics", 91000),
]
columns = ["id", "name", "department", "salary"]

# Create the DataFrame from the defined rows and columns
df = spark.createDataFrame(rows, columns)
df.printSchema()
df.show()

# Filter the DataFrame for employees with salary >= 85000 and calculate additional compensation columns
filtered_df = (
    df
    .filter(F.col("salary") >= 85000)
    .withColumn("annual_bonus", F.col("salary") * 0.10)
    .withColumn("total_comp", F.col("salary") + F.col("annual_bonus"))
    .select("name", "department", "salary", "annual_bonus", "total_comp")
    .orderBy(F.col("total_comp").desc())
)
filtered_df.show()

# Group the DataFrame by department and calculate summary statistics for each department
dept_summary = (
    df
    .groupBy("department")
    .agg(
        F.count("*").alias("headcount"),
        F.avg("salary").alias("avg_salary"),
        F.max("salary").alias("max_salary"),
    )
    .orderBy("department")
)
dept_summary.show()

# Calculate overall statistics for the entire DataFrame
overall_stats = df.agg(
    F.count("*").alias("total_rows"),
    F.count("salary").alias("non_null_salaries"),
    F.sum("salary").alias("total_payroll"),
    F.avg("salary").alias("overall_avg_salary"),
)
overall_stats.show()

# Stop the SparkSession to release resources
spark.stop()
