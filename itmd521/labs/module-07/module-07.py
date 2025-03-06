from pyspark.sql import SparkSession
from pyspark import SparkConf

# Step 3: Initialize Spark Session
spark = SparkSession.builder \
    .appName("MySQL_PySpark_Integration") \
    .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()