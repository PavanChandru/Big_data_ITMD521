import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, desc, substring

# Set up Spark session
spark = SparkSession.builder \
    .appName("ExploringFlightDelays") \
    .config("spark.sql.catalogImplementation", "hive") \
    .getOrCreate()

# Reduce log verbosity
spark.sparkContext.setLogLevel("ERROR")

# Get file path from command-line argument
file_path = sys.argv[1] 

# Load CSV into DataFrame
flight_data = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(file_path)

# Display first 10 rows
flight_data.show(n=10, truncate=False)

# Create temporary view
flight_data.createOrReplaceTempView("us_delay_flights_table")


# PART 1
# Query 1: Find all flights whose distance is greater than 1,000 miles
print("Query 1: Flights with distance greater than 1000 miles")
spark.sql("""
    SELECT distance, origin, destination
    FROM us_delay_flights_table
    WHERE distance > 1000
    ORDER BY distance DESC
""").show(10) 

# Query 2: find all flights between San Francisco (SFO) and Chicago (ORD) with at least a two-hour delay
print("Query 2: Flights with delays over 2 hours from SFO to ORD")
spark.sql("""
    SELECT date, delay, origin, destination
    FROM us_delay_flights_table
    WHERE delay > 120 AND origin = 'SFO' AND destination = 'ORD'
    ORDER BY delay DESC
""").show(10)

# Query 3: 
'''In the following
example, we want to label all US flights, regardless of origin and destination,
with an indication of the delays they experienced: Very Long Delays (> 6 hours),
Long Delays (2–6 hours), etc'''

print("Query 3: Categorizing flight delays")
spark.sql("""
    SELECT delay, origin, destination,
        CASE
            WHEN delay > 360 THEN 'Very Long Delays'
            WHEN delay > 120 THEN 'Long Delays'
            WHEN delay > 60 THEN 'Short Delays'
            WHEN delay > 0 THEN 'Tolerable Delays'
            WHEN delay = 0 THEN 'No Delays'
            ELSE 'Early'
        END AS Flight_Delays
    FROM us_delay_flights_table
    ORDER BY origin, delay DESC
""").show(10)

# Expressing the above code with equivalent DataFrame API Queries
flight_data.select("distance", "origin", "destination") \
    .filter(col("distance") > 1000) \
    .orderBy(desc("distance")) \
    .show(10)

# PART 2: 
'''From page 90-92, PDf 115-117, you will create a Table named us_delay_flights_tbl from the departuredelays.csv
Create a tempView of all flights with an origin of Chicago (ORD) and a month/day combo of between 03/01 and 03/15
Show the first 5 records of the tempView
Use the Spark Catalog to list the columns of table us_delay_flights_tbl
New Add this line to your spark-submit command to overcome the database already exists error'''

flight_data.write.mode("overwrite").saveAsTable("us_delay_flights_tbl")

# Create a temporary view of flights departing from Chicago (ORD) between March 1st and March 15th
flights_chicago = spark.sql("""
    SELECT *
    FROM us_delay_flights_tbl
    WHERE origin = 'ORD'
    AND (SUBSTRING(date, 1, 2) = '03' AND CAST(SUBSTRING(date, 4, 2) AS INT) BETWEEN 1 AND 15)
""")

# Create temp view and show first 5 records
flights_chicago.createOrReplaceTempView("flights_chicago_temp")
spark.sql("SELECT * FROM flights_chicago_temp LIMIT 5").show()

# PART 3:
'''Using the file: learning-spark-v2 > flights > departuredelays.csv

Read the file into a DataFrame, and apply the appropriate schema (ie first column should be of a Date Type). 
Using a DataFrameWriter, write the content out:

As a JSON
JSON as lz4
As a Parquet file'''

flight_data.write.mode("overwrite").json("json_data")
flight_data.write.mode("overwrite").option("compression", "lz4").json("output/json_data_lz4")
flight_data.write.mode("overwrite").parquet("parquet_data")

# PART 4: 
'''Using the departuredelays parquet file you created part III, read the content into a DataFrame,
select all records that have ORD (Chicago O'Hare as Origin) and write the results to a DataFrameWriter named orddeparturedelays

Use a .show(10) function to print out the first 10 lines'''

#Reading the content of the parquet file into a DataFrame
departure_delays_df = spark.read.parquet("parquet_data")

# Selecting records with ORD as the origin and displaying first 10 records
departure_delays_ord = departure_delays_df.filter(col("origin") == "ORD")
print("First 10 records with ORD as the origin:")
departure_delays_ord.show(10)

# Writing DataFrame to Parquet file
departure_delays_ord.write.mode("overwrite").parquet("ord_departure_delays.parquet")

# Stop Spark session
spark.stop()
