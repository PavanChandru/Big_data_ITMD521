from pyspark.sql import SparkSession
from pyspark import SparkConf

# Step 1: Initialize Spark Session
spark = SparkSession.builder \
    .appName("MySQL_PySpark_Integration") \
    .config("spark.jars", "/home/vagrant/pchandramouleswara/itmd521/labs/module-07/mysql-connector-j-8.0.33.jar") \
    .getOrCreate()


# Define connection properties
jdbc_url = "jdbc:mysql://localhost:3306/employees"
mysql_properties = {
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": "worker",
    "password": "cluster"
}


# Load tables from MySQL into PySpark DataFrames

titles_df = spark.read.jdbc(url=jdbc_url, table='titles', properties= mysql_properties)
salaries_df = spark.read.jdbc(url=jdbc_url, table='salaries', properties= mysql_properties)
employees_df = spark.read.jdbc(url=jdbc_url, table='employees', properties= mysql_properties)
dept_manager_df = spark.read.jdbc(url=jdbc_url, table='dept_manager', properties= mysql_properties)
dept_emp_latest_date_df = spark.read.jdbc(url=jdbc_url, table='dept_emp_latest_date', properties= mysql_properties)
dept_emp_df = spark.read.jdbc(url=jdbc_url, table='dept_emp', properties= mysql_properties)
departments_df = spark.read.jdbc(url=jdbc_url, table='departments', properties= mysql_properties)
current_dept_emp_df = spark.read.jdbc(url=jdbc_url, table='current_dept_emp', properties= mysql_properties)

'''# List of table names to process
table_names = [
    "current_dept_emp", "departments", "dept_emp", 
    "dept_emp_latest_date", "dept_manager", 
    "employees", "salaries", "titles"
]


# Loop through all the tables and load them into DataFrames
for table_name in table_names:
    jdbcDF = spark.read.jdbc(url=jdbc_url, table=table_name, properties=properties)

# Show the DataFrame 
print(f"Showing data from table: {table_name}")
jdbcDF.show()'''