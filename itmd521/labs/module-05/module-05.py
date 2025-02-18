import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, count, desc, avg, to_timestamp, weekofyear
# Get file path from command-line argument
file_path = sys.argv[1]  # Get the file path from the command line argument

# Initializing a SparkSession
spark_session = SparkSession.builder \
    .appName("SF Fire Calls Analysis") \
    .getOrCreate()

# Reading CSV data with inferred schema
df_fire_calls = spark_session.read.option("header", True).csv(file_path)

# Q1: Identify the distinct types of fire calls in 2018
fire_calls_2018 = df_fire_calls.filter(col("CallDate").like("%2018%"))
distinct_values_2018 = fire_calls_2018.select("CallType").distinct()
distinct_values_2018.show()



# Q2: Determine the months within 2018 with the highest count of fire calls


# Q3: Identify the San Francisco neighborhood with the highest number of fire calls in 2018

# Q4: Determine the neighborhoods with the worst response times to fire calls in 2018

# Q5: Identify the week in 2018 with the highest number of fire calls

# Q6: Explore the correlation between neighborhood, zip code, and the number of fire calls

# Q7: Demonstrate the use of Parquet files to store and read data
