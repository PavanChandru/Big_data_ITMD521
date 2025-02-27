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
# Query 1: Find flights with distance > 1000 miles
print("Query 1: Flights with distance greater than 1000 miles")
spark.sql("""
    SELECT distance, origin, destination
    FROM us_delay_flights_table
    WHERE distance > 1000
    ORDER BY distance DESC
""").show(10) 

# Query 2: Find flights from SFO to ORD with delay > 2 hours
print("Query 2: Flights with delays over 2 hours from SFO to ORD")
spark.sql("""
    SELECT date, delay, origin, destination
    FROM us_delay_flights_table
    WHERE delay > 120 AND origin = 'SFO' AND destination = 'ORD'
    ORDER BY delay DESC
""").show(10)

# Query 3: Categorizing flight delays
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
# Create Hive Table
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
#  Save Data in Different Formats
flight_data.write.mode("overwrite").json("json_data")
flight_data.write.mode("overwrite").option("compression", "lz4").json("output/json_data_lz4")
flight_data.write.mode("overwrite").parquet("parquet_data")

# PART 4: 
# Read Parquet and Filter ORD Departures
departure_delays_df = spark.read.parquet("parquet_data")

departure_delays_ord = departure_delays_df.filter(col("origin") == "ORD")
print("First 10 records with ORD as the origin:")
departure_delays_ord.show(10)

departure_delays_ord.write.mode("overwrite").parquet("ord_departure_delays.parquet")

# Stop Spark session
spark.stop()
