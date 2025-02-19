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

# Q1: What were all the different types of fire calls in 2018?
fire_calls_2018 = df_fire_calls.filter(col("CallDate").like("%2018%"))
distinct_values_2018 = fire_calls_2018.select("CallType").distinct()
distinct_values_2018.show()


ans = (df_fire_calls
       .select("CallType")
       .where(col("CallType").isNotNull() and col("CallDate").like("%2018%"))
       .distinct()
       )
ans.show()
                    


# Q2: What months within the year 2018 saw the highest number of fire calls?
fire_calls_2018 = df_fire_calls.filter(col("CallDate").like("%2018%"))
fire_calls_2018 = fire_calls_2018.withColumn("CallDate", to_timestamp(col("CallDate"), "mm/dd/yyyy"))
fire_calls_2018 = fire_calls_2018.withColumn("Month", month("CallDate"))
highest_calls_month = fire_calls_2018.groupBy("Month").count().orderBy(desc("count()"))
highest_calls_month.show()

# Q3: Which neighborhood in San Francisco generated the most fire calls in 2018?

# Q4: Which neighborhoods had the worst response times to fire calls in 2018?

# Q5: Which week in the year in 2018 had the most fire calls?

# Q6: Is there a correlation between neighborhood, zip code, and number of fire calls?

# Q7: How can we use Parquet files or SQL tables to store this data and read it back?
