from pyspark.sql import SparkSession
from pyspark import SparkConf

# Step 1: Initialize Spark Session
spark = SparkSession.builder \
    .appName("MySQL_PySpark_Integration") \
    .config("spark.jars", "/home/vagrant/pchandramouleswara/itmd521/labs/module-07/mysql-connector-j-8.0.33.jar") \
    .getOrCreate()

# Step 2: Define connection properties
jdbc_url = "jdbc:mysql://localhost:3306/employees"
mysql_properties = {
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": "worker",
    "password": "cluster"
}

# Step 3: Load tables from MySQL into PySpark DataFrames
titles_df = spark.read.jdbc(url=jdbc_url, table='titles', properties=mysql_properties)
salaries_df = spark.read.jdbc(url=jdbc_url, table='salaries', properties=mysql_properties)
employees_df = spark.read.jdbc(url=jdbc_url, table='employees', properties=mysql_properties)
dept_manager_df = spark.read.jdbc(url=jdbc_url, table='dept_manager', properties=mysql_properties)
dept_emp_latest_date_df = spark.read.jdbc(url=jdbc_url, table='dept_emp_latest_date', properties=mysql_properties)
dept_emp_df = spark.read.jdbc(url=jdbc_url, table='dept_emp', properties=mysql_properties)
departments_df = spark.read.jdbc(url=jdbc_url, table='departments', properties=mysql_properties)
current_dept_emp_df = spark.read.jdbc(url=jdbc_url, table='current_dept_emp', properties=mysql_properties)

# Step 4: Perform the join between employees and salaries DataFrames
joined_df = employees_df.join(salaries_df, employees_df.emp_no == salaries_df.emp_no)

# Show a preview of the data
joined_df.show(10)

# Step 5: Write the joined DataFrame into a Parquet file
output_parquet_path = "/home/vagrant/pchandramouleswara/itmd521/labs/module-07/employee_salaries_parquet_output"
joined_df.write.mode("overwrite").parquet(output_parquet_path)

# Step 6: Read the Parquet file back into a DataFrame
parquet_df = spark.read.parquet(output_parquet_path)

# Step 7: Write the DataFrame back to MySQL with partitioning
parquet_df.write \
    .format('jdbc') \
    .option('url', jdbc_url) \
    .option('dbtable', 'employee_salaries') \
    .option('user', 'worker') \
    .option('password', 'cluster') \
    .option('driver', 'com.mysql.cj.jdbc.Driver') \
    .option('numPartitions', 4) \
    .mode('overwrite') \
    .save()

# Print success message
print('Data successfully processed and saved to MySQL.')

# Step 8: Stop the Spark session
spark.stop()
