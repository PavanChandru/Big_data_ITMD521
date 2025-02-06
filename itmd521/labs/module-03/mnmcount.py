import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import count


spark = (SparkSession
         .builder
         .appName("PythonMnMCount")
         .getOrCreate())

mnm_file = sys.argv[1]
# 3To read from the dataset
mnm_df = (spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(mnm_file))

count_mnm_df = (mnm_df
                .select("State", "Color", "Count")
                .groupBy("State", "Color")
                .sum("Count")
                .orderBy("sum(Count)", ascending = False))

count_mnm_df.show(n=10, truncate = False)

print("Total Rows = %d" % (count_mnm_df.count()))
#5 to filter data for CA
ca_count_mnm_df = (mnm_df
                   .select("State", "Color", "Count") 
                    .where(mnm_df.State == "CA") 
                    .groupBy("State", "Color") 
                    .agg(count("Count").alias("Total")) 
                    .orderBy("Total", ascending=False))

#4 to find the sate and color of the top 2 highest count 
ca_count_mnm_df.show(n=10, truncate=False)

#5 to find least count and color in CA
print("Least count and color in CA:")
ca_count_mnm_df.orderBy("Total", ascending=True).show(1, truncate=False)
spark.stop()