import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# Get file path from command-line argument
file_path = sys.argv[1] 

# Initializing SparkSession
spark_session = SparkSession.builder \
    .appName("ExploringFlightDelays") \
    .config("spark.sql.catalogImplementation", "hive") \
    .getOrCreate()

#Reading the CSV file into a Spark DataFrame
flight_data = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(file_path)

# Displaying the first 10 rows of the DataFrame
flight_data.show(n=10, truncate=False)
