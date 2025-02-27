import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, desc

# Get file path from command-line argument
file_path = sys.argv[1] 

# Initializing SparkSession
spark_session = SparkSession.builder \
    .appName("ExploringFlightDelays") \
    .config("spark.sql.catalogImplementation", "hive") \
    .getOrCreate()

#Reading the CSV file into a Spark DataFrame
flight_data = spark_session.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(file_path)

# Displaying the first 10 rows of the DataFrame
flight_data.show(n=10, truncate=False)

#Creating a temporary view of DataFrame
flight_data.createOrReplaceTempView("us_delay_flights_table")
'''
Part-1 Using the departuredelays.csv file, in a single file called module-06.py convert the remaining two Spark SQL queries 
from printed page 87 or page 111 of the PDF into Spark DataFrame APIs.
'''
#Query 1
# Find all flights whose distance is greater than 1,000 miles

spark_session.sql("""SELECT distance, origin, destination
FROM us_delay_flights_table WHERE distance > 1000
ORDER BY distance DESC""").show(10) 
#Query 2
#find all flights between San Francisco (SFO) and Chicago (ORD) with at least a two-hour delay

spark_session.sql("""SELECT date, delay, origin, destination
FROM us_delay_flights_table
WHERE delay > 120 AND ORIGIN = 'SFO' AND DESTINATION = 'ORD'
ORDER by delay DESC""").show(10)

#Query 3
'''In the following
example, we want to label all US flights, regardless of origin and destination,
with an indication of the delays they experienced: Very Long Delays (> 6 hours),
Long Delays (2–6 hours), etc.
'''

spark_session.sql("""SELECT delay, origin, destination,
CASE
WHEN delay > 360 THEN 'Very Long Delays'
WHEN delay > 120 AND delay < 360 THEN 'Long Delays'
WHEN delay > 60 AND delay < 120 THEN 'Short Delays'
WHEN delay > 0 and delay < 60 THEN 'Tolerable Delays'
WHEN delay = 0 THEN 'No Delays'
ELSE 'Early'
END AS Flight_Delays
FROM us_delay_flights_table
ORDER BY origin, delay DESC""").show(10)


#Expressing the above three Queries with an equivalesnt DataFrame API query

(flight_data.select("distance", "origin", "destination")
.where(col("distance") > 1000)
.orderBy(desc("distance"))).show(10)


'''
PART -2 
From page 90-92, PDf 115-117, you will create a Table named us_delay_flights_tbl from the departuredelays.csv
Create a tempView of all flights with an origin of Chicago (ORD) and a month/day combo of between 03/01 and 03/15
Show the first 5 records of the tempView
Use the Spark Catalog to list the columns of table us_delay_flights_tbl
New Add this line to your spark-submit command to overcome the database already exists error
--conf spark.sql.catalogImplementation=hive
Example: spark-submit --conf spark.sql.catalogImplementation=hive module-06.py ./departuredelays.csv'''

#Creating a table named as us_delay_flights_tbl
flight_data.write.saveAsTable("us_delay_flights_tbl")


# Create a temporary view of flights departing from Chicago (ORD) between March 1st and March 15th
flights_chicago = spark_session.sql("""
SELECT *
FROM us_delay_flights_tbl
WHERE origin = 'ORD'
AND (SUBSTRING(date, 1, 2) = '03' AND CAST(SUBSTRING(date, 4, 2) AS INT) BETWEEN 1 AND 15)
""")

# Create a temporary view
flights_chicago.createOrReplaceTempView("flights_chicago_temp")

result = spark_session.sql("SELECT * FROM flights_chicago_temp LIMIT 5")
result.show()


'''
PART - 3

Using the file: learning-spark-v2 > flights > departuredelays.csv

Read the file into a DataFrame, and apply the appropriate schema (ie first column should be of a Date Type). 
Using a DataFrameWriter, write the content out:

As a JSON
JSON as lz4
As a Parquet file

For all files use mode as overwrite so that I can run your program and your work will overwrite any previous work. 
Keep the filename the same, departuredelays.
'''

# Write DataFrame as JSON
flight_data.write.mode("overwrite").json("json_data")

# Write JSON as lz4-compressed JSON
flight_data.write.mode("overwrite") \
    .option("compression", "lz4") \
    .json("output/json_data_lz4")

# Write as Parquet file
flight_data.write.mode("overwrite").parquet("parquet_data")


'''
PART - 4
Using the departuredelays parquet file you created part III, read the content into a DataFrame,
select all records that have ORD (Chicago O'Hare as Origin) and write the results to a DataFrameWriter named orddeparturedelays

Use a .show(10) function to print out the first 10 lines
Save as type Parquet
'''

# Reading the content of the parquet file into a DataFrame
departure_delays_df = spark_session.read.parquet("flight_data.parquet")


# Selecting records with ORD as the origin
departure_delays_ord = departure_delays_df.filter(col("origin") == "ORD")


# Displaying the first 10 records with ORD as the origin
print("First 10 records with ORD as the origin:")
departure_delays_ord.show(10)


# Writing DataFrame to Parquet file
departure_delays_ord.write.mode("overwrite").parquet("ord_departure_delays.parquet")

# Stopping SparkSession
spark_session.stop()
