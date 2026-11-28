import os
import sys
from pyspark.sql import SparkSession

# Set environment variables for PySpark to use the current Python executable and remove SPARK_HOME if set
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.pop("SPARK_HOME", None)

# Create SparkSession with custom configurations including log4j2 properties for logging
spark = (
    SparkSession.builder
    .appName("Test")
    .master("local[1]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.driver.extraJavaOptions", "-Dlog4j2.configurationFile=file:///C:/Projects/Python/PySpark/pyspark_01/conf/log4j2.properties")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .getOrCreate()
)

# Add right here—after SparkSession is created and before DataFrame actions
spark.sparkContext.setLogLevel("ERROR")

# Create a simple DataFrame and show its contents
df = spark.createDataFrame([("Alice", 1), ("Bob", 2)], ["Name", "ID"])
df.show()
spark.stop()