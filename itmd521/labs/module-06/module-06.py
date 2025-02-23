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
flight_data.createOrReplaceTempView("us_delay_flights_tbl")
'''
Part-1 Using the departuredelays.csv file, in a single file called module-06.py convert the remaining two Spark SQL queries 
from printed page 87 or page 111 of the PDF into Spark DataFrame APIs.
'''
#Query 1
# Find all flights whose distance is greater than 1,000 miles

spark_session.sql("""SELECT distance, origin, destination
FROM us_delay_flights_tbl WHERE distance > 1000
ORDER BY distance DESC""").show(10) 
#Query 2
#find all flights between San Francisco (SFO) and Chicago (ORD) with at least a two-hour delay

spark_session.sql("""SELECT date, delay, origin, destination
FROM us_delay_flights_tbl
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
FROM us_delay_flights_tbl
ORDER BY origin, delay DESC""").show(10)


#Expressing the above three Queries with an equivalesnt DataFrame API query

(flight_data.select("distance", "origin", "destination")
.where(col("distance") > 1000)
.orderBy(desc("distance"))).show(10)