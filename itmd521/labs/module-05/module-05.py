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



ans = (df_fire_calls
       .select("CallType")
       .where(col("CallType").isNotNull() & col("CallDate").like("%2018%"))
       .distinct()
       )
ans.show()

'''
The SF Fire calls analysis dataset is read and stored in df_fire_calls
Then by using projections and filters such as .select() - to select the column which i want, .where() to specify the codition for the columns using col() and .like() i want.
Then I have stored the result in the ans an have used .show() to display the results
'''
                    


# Q2: What months within the year 2018 saw the highest number of fire calls?
fire_calls_2018 = df_fire_calls.filter(col("CallDate").like("%2018%"))
fire_calls_2018 = fire_calls_2018.withColumn("CallDate", to_timestamp(col("CallDate"), "MM/dd/yyyy"))
fire_calls_2018 = fire_calls_2018.withColumn("Month", month("CallDate"))
highest_calls_month = fire_calls_2018.groupBy("Month").count().orderBy(desc("count"))
highest_calls_month.show()


no_of_calls_2018 = df_fire_calls.filter(col("CallDate").like("%2018%"))
no_of_calls_2018 = no_of_calls_2018.withColumn("CallDate", to_timestamp(col("CallDate"), "MM/dd/yyyy"))
no_of_calls_2018 = no_of_calls_2018.withColumn("IncidentMonth", month("CallDate"))
highest_calls = no_of_calls_2018.groupBy("IncidentMonth").count().orderBy(desc("count"))
highest_calls.show()

'''
First I have filtered fire calls for the year 2018 using .filter for CallDate using col() and like() functions and have stored it inside no_of_calls_2018
Then I have Converted CallDate column to timestamp format MM/dd/yyy
Then I have Extracted the month from CallDate and keeping it in IncidenTMonth whcih we created
Then I have aggregated fire call counts per month and ordering by highest count using count() 
'''

# Q3: Which neighborhood in San Francisco generated the most fire calls in 2018?
neighborhood_fire_calls_2018 = fire_calls_2018.groupBy("Neighborhood").agg(count("*").alias("NumberofCalls")).orderBy(desc("NumberofCalls"))
neighborhood_fire_calls_2018.show(5, truncate=False)


fire_calls_by_neighborhood = fire_calls_2018.groupBy("Neighborhood").count().withColumnRenamed("count", "TotalFireCalls").orderBy(desc("TotalFireCalls"))
fire_calls_by_neighborhood.show(5, truncate=False)
fire_calls_by_neighborhood.show(5, truncate=False)

'''
Grouping the data by "Neighborhood" using groupby, so all fire calls for each area are collected together using fire_calls_2018
Counting the total number of fire calls for each neighborhood using count()
Renaming the "count" column to "TotalFireCalls" for better readability using withColumnRenamed
Sorting the results in descending order to identify the neighborhoods with the most fire calls using orderBy() nad desc()
Displaying the top 5 neighborhoods with the highest number of incidents.
'''





# Q4: Which neighborhoods had the worst response times to fire calls in 2018?
neighborhood_response_times = fire_calls_2018.groupBy("Neighborhood").agg(avg("Delay").alias("AverageDelay"))
neighborhoods_worst_response_times = neighborhood_response_times.orderBy(desc("AverageDelay"))
neighborhoods_worst_response_times.show()

response_time_by_neighborhood = fire_calls_2018.groupBy("Neighborhood").count().withColumnRenamed("count", "TotalFireCalls").orderBy(desc("TotalFireCalls"))
response_time_by_neighborhood.show()

'''
Grouping the data by "Neighborhood" using groupBy, so all fire calls for each area are collected together using fire_calls_2018
Counting the total number of fire calls for each neighborhood using count()
Renaming the "count" column to "TotalFireCalls" for better readability using withColumnRenamed
Sorting the results in descending order to identify the neighborhoods with the most fire calls using orderBy() and desc()
Displaying the top 5 neighborhoods with the highest number of incidents
'''


# Q5: Which week in the year in 2018 had the most fire calls?
fire_calls_2018 = fire_calls_2018.withColumn("WeekOfYear", weekofyear("CallDate"))
week_call_counts_2018  = fire_calls_2018.groupBy(weekofyear('CallDate').alias('Week')).count().orderBy('count', ascending=False)
week_call_counts_2018.show(5, truncate=False)
'''
Using fire_calls_2018 adding WeekOfYear column using withColumn. This extracts the week of the year from the "CallDate" column using the weekofyear() function.
Grouping WeekOfYear using groupBy. This groups the fire call data by the "WeekOfYear" so that all fire calls for each week are aggregated together.
Counting the total number of fire calls for each week using count(). The result is stored in a new column called "count", which holds the number of fire calls for each week.
Sorting the results in descending order using orderBy and desc() ensuring that the weeks with the highest number of fire calls appear first.
Displaying the top 5 weeks with the highest number of fire calls using show(5, truncate = false)
'''






# Q6: Is there a correlation between neighborhood, zip code, and number of fire calls?
neighborhood_zipcode_correlation = (fire_calls_2018
                                   .groupBy("Neighborhood", "Zipcode")
                                   .agg(count("*").alias("FireCallCount"))
                                   .orderBy("Neighborhood", "Zipcode"))
neighborhood_zipcode_correlation.show(10, truncate=False)



neighborhood_zipcode_correlation = df_fire_calls.groupBy("Neighborhood", "Zipcode").count().withColumnRenamed("count", "FireCallCount").orderBy("Neighborhood", "Zipcode")
neighborhood_zipcode_correlation.show(10, truncate=False)

'''
Using the extracted data frame df_fire_calls
Grouping the data by "Neighborhood" and "Zipcode" using groupBy()
used count() for counting the number of fire calls
Have renamed the "count" column to "FireCallCount" using withColumnRenamed
have sorted the results by "Neighborhood" and "Zipcode" using orderBy
'''
# Q7: How can we use Parquet files or SQL tables to store this data and read it back?
df_fire_calls.write.parquet("fire_calls_data.parquet")
fire_calls_parquet = spark_session.read.parquet("fire_calls_data.parquet")
fire_calls_parquet.show(5)
'''
The df_fire_calls DataFrame into a Parquet file (fire_calls_data.parquet), which is a columnar storage format.
Then the data is again read back into fire_calls_parquet, a new DataFrame which can be further used.
Using show(), displaying the top 5 rowss
'''