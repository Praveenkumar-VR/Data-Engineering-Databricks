# Databricks notebook source
# MAGIC %md
# MAGIC ###First Import all required libraries & Create spark session object

# COMMAND ----------

# MAGIC %md
# MAGIC ##1. Write SQL statements to create:
# MAGIC 1. A catalog named telecom_catalog_assign
# MAGIC 2. A schema landing_zone
# MAGIC 3. A volume landing_vol
# MAGIC 4. Using dbutils.fs.mkdirs, create folders:<br>
# MAGIC /Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/
# MAGIC /Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/
# MAGIC /Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/
# MAGIC 5. Explain the difference between (Just google and understand why we are going for volume concept for prod ready systems):<br>
# MAGIC a. Volume vs DBFS/FileStore<br>
# MAGIC b. Why production teams prefer Volumes for regulated data<br>

# COMMAND ----------

# MAGIC %sql
# MAGIC create catalog if  not exists telecom_catalog_assign;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC create database if not exists  telecom_catalog_assign.landing_zone;

# COMMAND ----------

# MAGIC %sql
# MAGIC create volume if  not exists  telecom_catalog_assign.landing_zone.landing_vol;

# COMMAND ----------

dbutils.fs.mkdirs("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/")
dbutils.fs.mkdirs("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/")
dbutils.fs.mkdirs("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/")

# COMMAND ----------

# MAGIC %md
# MAGIC ###Volumes vs. DBFS / FileStore
# MAGIC **Security & Access:** Volumes use Unity Catalog permissions (READ/WRITE) so only authorized users can access files. DBFS / FileStore has no built-in access controls—anyone in the workspace can view or edit the files.<br>
# MAGIC **Sharing Across Workspaces:** Volumes live in the three-level namespace (/Volumes/catalog/schema/volume) and can be shared across workspaces. DBFS is locked to a single workspace.<br>
# MAGIC Cluster & Serverless Support: Volumes work with Serverless compute and multi-user Shared clusters. DBFS mounts are blocked on Serverless and insecure on shared clusters.<br>
# MAGIC **No Hardcoded Keys:** Volumes use Unity Catalog Storage Credentials behind the scenes, removing the need for legacy DBFS mount scripts or exposed cloud keys.
# MAGIC **Data Safety:** DBFS root files are tied to the workspace and get wiped if the workspace is deleted. Volumes store data safely in managed or external cloud storage.<br>
# MAGIC **Production teams prefer Volumes for regulated data**<br>
# MAGIC Production teams prefer Volumes for regulated data because Volumes provide centralized access control and data governance through Unity Catalog. They help protect sensitive data by allowing only authorized users to access it. They also support security and compliance requirements

# COMMAND ----------

# MAGIC %md
# MAGIC ##2.Data files to use in this usecase:
# MAGIC customer_csv = '''
# MAGIC 101,Arun,31,Chennai,PREPAID
# MAGIC 102,Meera,45,Bangalore,POSTPAID
# MAGIC 103,Irfan,29,Hyderabad,PREPAID
# MAGIC 104,Raj,52,Mumbai,POSTPAID
# MAGIC 105,,27,Delhi,PREPAID
# MAGIC 106,Sneha,abc,Pune,PREPAID
# MAGIC '''
# MAGIC
# MAGIC usage_tsv = '''customer_id\tvoice_mins\tdata_mb\tsms_count
# MAGIC 101\t320\t1500\t20
# MAGIC 102\t120\t4000\t5
# MAGIC 103\t540\t600\t52
# MAGIC 104\t45\t200\t2
# MAGIC 105\t0\t0\t0
# MAGIC '''
# MAGIC
# MAGIC tower_logs_region1 = '''event_id|customer_id|tower_id|signal_strength|timestamp
# MAGIC 5001|101|TWR01|-80|2025-01-10 10:21:54
# MAGIC 5004|104|TWR05|-75|2025-01-10 11:01:12
# MAGIC '''

# COMMAND ----------

customer_csv = """customer_id,name,age,city,plan
101,Arun,31,Chennai,PREPAID
102,Meera,45,Bangalore,POSTPAID
103,Irfan,29,Hyderabad,PREPAID
104,Raj,52,Mumbai,POSTPAID
105,,27,Delhi,PREPAID
106,Sneha,abc,Pune,PREPAID"""


usage_tsv = """customer_id\tvoice_mins\tdata_mb\tsms_count
101\t320\t1500\t20
102\t120\t4000\t5
103\t540\t600\t52
104\t45\t200\t2
105\t0\t0\t0"""


tower_logs_region1 = """event_id|customer_id|tower_id|signal_strength|timestamp
5001|101|TWR01|-80|2025-01-10 10:21:54
5004|104|TWR05|-75|2025-01-10 11:01:12"""

# COMMAND ----------

base_path = "/Volumes/telecom_catalog_assign/landing_zone/landing_vol"

customer_path = f"{base_path}/customer"
usage_path = f"{base_path}/usage"
tower_region1_path = f"{base_path}/tower/region1"


# COMMAND ----------

# MAGIC %md
# MAGIC  Write a command to validate whether files were successfully copied

# COMMAND ----------


dbutils.fs.put(f"{customer_path}/customer.csv",customer_csv,True)
dbutils.fs.put(f"{usage_path}/usage.tsv",usage_tsv,True)
dbutils.fs.put(f"{tower_region1_path}/tower_logs.txt",tower_logs_region1,True)

print("All files created successfully!")

# COMMAND ----------

display(dbutils.fs.ls(base_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ##3. Spark Directory Read Use Cases
# MAGIC 1. Read all tower logs using:
# MAGIC Path glob filter (example: *.csv)
# MAGIC Multiple paths input
# MAGIC Recursive lookup
# MAGIC
# MAGIC 2. Demonstrate these 3 reads separately:
# MAGIC Using pathGlobFilter
# MAGIC Using list of paths in spark.read.csv([path1, path2])
# MAGIC Using .option("recursiveFileLookup","true")
# MAGIC
# MAGIC 3. Compare the outputs and understand when each should be used.

# COMMAND ----------

df=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header=True,inferSchema=True,sep=",")
display(df)
df.printSchema()

# COMMAND ----------


#Using pathGlobFilter
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1//",pathGlobFilter="*.txt",recursiveFileLookup=True,sep="|",inferSchema=True,header=True)
df.printSchema()
display(df)

#Using list of paths in spark.read.csv([path1, path2])
df1 =  spark.read.csv(["/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt"],inferSchema=True,header=True,pathGlobFilter="tower*",recursiveFileLookup=True,sep ="|")
display(df1)

#option("recursiveFileLookup","true")
df2 = spark.read.option("recursiveFileLookup","true").csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/",inferSchema=True,header=True,sep="|")
display(df2)


# COMMAND ----------

# MAGIC %md
# MAGIC **3.Compare the outputs and understand when each should be used.**<br>
# MAGIC "PathGlobFilter is used to filter files based on file names or extensions. List of paths is used to read specific multiple files. RecursiveFileLookup is used to read files from nested subdirectories. Each method is selected based on the file reading requirement."
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##4. Schema Inference, Header, and Separator
# MAGIC 1. Try the Customer, Usage files with the option and options using read.csv and format function:<br>
# MAGIC header=false, inferSchema=false<br>
# MAGIC or<br>
# MAGIC header=true, inferSchema=true<br>
# MAGIC 2. Write a note on What changed when we use header or inferSchema  with true/false?<br>
# MAGIC 3. How schema inference handled “abc” in age?<br>

# COMMAND ----------

df=spark.read.format("csv").option("header","true").option("inferSchema","true").option("sep",",").load("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv")
display(df)
data=spark.read.format("csv").option("header","true").option("inferSchema","true").option("sep","\t").load("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/")
display(data)

df = spark.read.options(header="True", inferSchema="True", recursiveFileLookup="True",sep="\t").csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/")
display(df)
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **2.Write a note on What changed when we use header or inferSchema with true/false?**<br>
# MAGIC **Header**<br>
# MAGIC "Header" is used to specify whether the first row contains column names or data.<br>
# MAGIC header=True → First row is treated as column names.<br>
# MAGIC header=False → First row is treated as a data row. <br>Spark gives default column names like _c0, _c1, _c2.<br>
# MAGIC **InferSchema**<br>
# MAGIC "InferSchema" is used to identify the data types of columns automatically.<br>
# MAGIC inferSchema=True → Spark automatically identifies data types like Integer, String, Double, etc.<br>
# MAGIC inferSchema=False → All columns are read as StringType by default.
# MAGIC
# MAGIC **3.How schema inference handled “abc” in age?**<br>
# MAGIC When a column contains both numbers and text, schema inference may choose StringType to handle all values in that column.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##5. Column Renaming Usecases
# MAGIC 1. Apply column names using string using toDF function for customer data
# MAGIC 2. Apply column names and datatype using the schema function for usage data
# MAGIC 3. Apply column names and datatype using the StructType with IntegerType, StringType, TimestampType and other classes for towers data 

# COMMAND ----------

result=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/",inferSchema=True,header=True).toDF("customer_id","customer_name:,","customer_age","customer_address","customer_plans")
display(result)
result.printSchema()
result.show(3)

# COMMAND ----------

df=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,inferSchema=True,sep="|")
df.show()

# COMMAND ----------

data=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/",header=True,inferSchema=True,sep=" ")
display(data)
data=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/",header=True,inferSchema=True,sep=" ,")
display(data)


# COMMAND ----------

from pyspark.sql.types import StructField,StructType,IntegerType
usage_schema=StructType([
    StructField("customer_id",IntegerType(),True),
    StructField("customer_voice",IntegerType(),True),
    StructField("customer_data_MB",IntegerType(),True),
    StructField("customer_sms_count",IntegerType(),True)
])
data=spark.read.schema(usage_schema).csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header=True,sep="\t")
display(data)
data.show(3)

# COMMAND ----------

from pyspark.sql.types import StructField,StructType,StringType,TimestampType,IntegerType
tower=StructType([StructField("eventt_id",IntegerType(),True),
                  StructField("customer_id",IntegerType(),True),
                  StructField("tower_id",StringType(),True),
                  StructField("single_strength",IntegerType(),True),
                  StructField("time_stamp",TimestampType(),True)

                  ])
data=spark.read.schema(tower).csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|")
display(data) 
data.show(2)


# COMMAND ----------

df=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|",inferSchema=True)
display(df)
df.write.save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/custs - Copy.csv",format="csv",mode="overwrite",header=True)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ##6. Write Operations (Data Conversion/Schema migration) – CSV Format Usecases
# MAGIC 1. Write customer data into CSV format using overwrite mode
# MAGIC 2. Write usage data into CSV format using append mode
# MAGIC 3. Write tower data into CSV format with header enabled and custom separator (|)
# MAGIC 4. Read the tower data in a dataframe and show only 5 rows.
# MAGIC 5. Download the file into local from the catalog volume location and see the data of any of the above files opening in a notepad++.

# COMMAND ----------

df=spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header=True,sep=",",inferSchema=True)
display(df)
df.write.save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_json",format="json",mode="overwrite",header=True)
display(df)


#Write customer data into CSV format using "overwrite mode"
df= spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv")
df.write.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/cust_rewrite",mode="overwrite",sep = ",")
display(df)

#Write usage data into CSV format using append mode
df1 = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header = True,sep ="\t")
display(df1)
df1.write.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_rewrite",header = True,mode="append",sep = ",")
display(df1)

#Write tower data into CSV format with header enabled and custom separator (|)
df3= spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header = True,sep ="|")
display(df3)
df3.write.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_rewrite",header = True,sep = "|",mode  = "overwrite")

#Read the tower data in a dataframe and show only 5 rows.
tower_data = spark.read.csv ("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_rewrite",header = True,sep = "|")
display(tower_data.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ##7. Write Operations (Data Conversion/Schema migration)– JSON Format Usecases
# MAGIC 1. Write customer data into JSON format using overwrite mode
# MAGIC 2. Write usage data into JSON format using append mode and snappy compression format
# MAGIC 3. Write tower data into JSON format using ignore mode and observe the behavior of this mode
# MAGIC 4. Read the tower data in a dataframe and show only 5 rows.
# MAGIC 5. Download the file into local harddisk from the catalog volume location and see the data of any of the above files opening in a notepad++.

# COMMAND ----------

df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv")
df.write.json("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_json",mode="overwrite")

#Write usage data into JSON format using append mode and snappy compression format
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",sep="\t",header=True)
df.write.json("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_json",mode="append",compression="snappy")

#Write tower data into JSON format using ignore mode and observe the behavior of this mode
df= spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",sep = "|",header = True)
df.write.json("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_logs_json",mode="ignore")

#Read the tower data in a dataframe and show only 5 rows.
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|")
df.show(5)
display(df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ##8. Write Operations (Data Conversion/Schema migration) – Parquet Format Usecases
# MAGIC 1. Write customer data into Parquet format using overwrite mode and in a gzip format
# MAGIC 2. Write usage data into Parquet format using error mode
# MAGIC 3. Write tower data into Parquet format with gzip compression option
# MAGIC 4. Read the usage data in a dataframe and show only 5 rows.
# MAGIC 5. Download the file into local harddisk from the catalog volume location and see the data of any of the above files opening in a notepad++.
# MAGIC

# COMMAND ----------


#Write customer data into Parquet format using overwrite mode and in a gzip format
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header=True)
df.write.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_parquet/",mode="overwrite",compression="gzip")
df.show()

#Write usage data into Parquet format using error mode
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header=True,sep="\t")
df.write.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_parquet/",mode="overwrite",compression="snappy")

#Write tower data into Parquet format with gzip compression option
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|")
df.write.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs_parquet/",mode="overwrite",compression="gzip")
display(df)

#Read the usage data in a dataframe and show only 5 rows
df = spark.read.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_parquet/")
df.show(5)
display(df.limit(5))


# COMMAND ----------

# MAGIC %md
# MAGIC ##9. Write Operations (Data Conversion/Schema migration) – Orc Format Usecases
# MAGIC 1. Write customer data into ORC format using overwrite mode
# MAGIC 2. Write usage data into ORC format using append mode
# MAGIC 3. Write tower data into ORC format and see the output file structure
# MAGIC 4. Read the usage data in a dataframe and show only 5 rows.
# MAGIC 5. Download the file into local harddisk from the catalog volume location and see the data of any of the above files opening in a notepad++.

# COMMAND ----------

df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header=True)
df.write.orc("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_orc/",mode="overwrite")
df.show()

#Write usage data into ORC format using append mode
df1 = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header=True,sep="\t")
df1.write.orc("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_orc/",mode="append")
df.show()

#Write tower data into ORC format and see the output file structure
df2 = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|")
df2.write.orc("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_logs_orc/",mode="overwrite")
display(dbutils.fs.ls("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_logs_orc/"))
        
#Read the tower data in a dataframe and show only 5 rows
df = spark.read.orc("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_logs_orc/")
df.show(5)
display(df.limit(5))


# COMMAND ----------

# MAGIC %md
# MAGIC ##10. Write Operations (Data Conversion/Schema migration) – Delta Format Usecases
# MAGIC 1. Write customer data into Delta format using overwrite mode
# MAGIC 2. Write usage data into Delta format using append mode
# MAGIC 3. Write tower data into Delta format and see the output file structure
# MAGIC 4. Read the usage data in a dataframe and show only 5 rows.
# MAGIC 5. Download the file into local harddisk from the catalog volume location and see the data of any of the above files opening in a notepad++.
# MAGIC 6. Compare the parquet location and delta location and try to understand what is the differentiating factor, as both are parquet files only.
# MAGIC

# COMMAND ----------


#Write customer data into Delta format using overwrite mode
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header =True).toDF("customer_id","customer_name","age","city","payment")
df.write.format("delta").mode("overwrite").option("overwriteSchema","true").save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_delta/")
df.show()
#df.write.delta("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_ delta",mode = "overwrite")

#Write usage data into Delta format using append mode
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header=True,sep="\t",inferSchema=True)
df = df.withColumnRenamed("sms_count ", "sms_count")
df.write.format("delta").mode("append").save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_delta/")
df.show()

#Write tower data into Delta format and see the output file structure
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/region1/tower_logs.txt",header=True,sep="|")
df.write.format("delta").mode("overwrite").save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_delta")
display(dbutils.fs.ls("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/tower/tower_delta"))

#Read the usage data in a dataframe and show only 5 rows
df = spark.read.format("delta").load("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_delta")
df.show(5)
display(df.limit(5))


# COMMAND ----------


print("PARQUET LOCATION ")
display(dbutils.fs.ls("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_parquet/"))


print("DELTA LOCATION")
display(dbutils.fs.ls("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_delta/"))


# COMMAND ----------

# MAGIC %md
# MAGIC ##11. Write Operations (Lakehouse Usecases) – Delta table Usecases
# MAGIC 1. Write customer data using saveAsTable() as a managed table
# MAGIC 2. Write usage data using saveAsTable() with overwrite mode
# MAGIC 3. Drop the managed table and verify data removal
# MAGIC 4. Go and check the table overview and realize it is in delta format in the Catalog.
# MAGIC 5. Use spark.read.sql to write some simple queries on the above tables created.
# MAGIC

# COMMAND ----------


#Write customer data using saveAsTable() as a managed table
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv",header=True).toDF("customer_id","customer_name","age","city","payment")
df.write.format("delta").mode("overwrite").saveAsTable("telecom_catalog_assign.landing_zone.customer_table")

#Write usage data using saveAsTable() with overwrite mode
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",header=True,sep="\t")
df = df.withColumnRenamed("sms_count ", "sms_count")
df.write.format("delta").mode("overwrite").saveAsTable("telecom_catalog_assign.landing_zone.usage_table")

#Use spark.read.sql to write some simple queries on the above tables created.
display(spark.sql("select * from telecom_catalog_assign.landing_zone.usage_table"))

# COMMAND ----------

# MAGIC %md
# MAGIC Drop the managed table and verify data removal
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ##12. Write Operations (Lakehouse Usecases) – Delta table Usecases
# MAGIC 1. Write customer data using insertInto() in a new table and find the behavior
# MAGIC 2. Write usage data using insertTable() with overwri

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC insert into telecom_catalog_assign.landing_zone.customer_table values(107,"Praveen",23,"chennai","POSTPAID");
# MAGIC select * from telecom_catalog_assign.landing_zone.customer_table;

# COMMAND ----------

#Write usage data using insertTable() with overwrite mode
df = spark.sql("select * from telecom_catalog_assign.landing_zone.usage_table")
df.write.format("delta").saveAsTable("telecom_catalog_assign.landing_zone.usage_table1")
df.write.mode("overwrite").insertInto("telecom_catalog_assign.landing_zone.usage_table1")
     

# COMMAND ----------

# MAGIC %md
# MAGIC ##13. Write Operations (Lakehouse Usecases) – Delta table Usecases
# MAGIC 1. Write customer data into XML format using rowTag as cust
# MAGIC 2. Write usage data into XML format using overwrite mode with the rowTag as usage
# MAGIC 3. Download the xml data and open the file in notepad++ and see how the xml file looks like.

# COMMAND ----------


#Write customer data into XML format using rowTag as cust
df = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer.csv")
df.write.mode("ignore").xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_XML/",rowTag=("cust"))
display(spark.read.xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_XML/",rowTag=("cust")))



#Write usage data into XML format using overwrite mode with the rowTag as usage
df1 = spark.read.csv("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage.tsv",sep="\t")
df.write.xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_xml",rowTag="cust")
display(spark.read.xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/usage/usage_xml/",rowTag="cust"))
     

# COMMAND ----------

# MAGIC %md
# MAGIC ##14. Compare all the downloaded files (csv, json, orc, parquet, delta and xml) 
# MAGIC 1. Capture the size occupied between all of these file formats and list the formats below based on the order of size from small to big.

# COMMAND ----------

# MAGIC %md
# MAGIC Capture the size occupied between all of these file formats and list the formats below based on the order of size from small to big.<br>
# MAGIC
# MAGIC customer data<br>
# MAGIC
# MAGIC File format	Size (KB)<br>
# MAGIC CSV	0.163 KB<br>
# MAGIC JSON	0.40 KB<br>
# MAGIC XML	0.447 KB<br>
# MAGIC ORC	0.939 KB<br>
# MAGIC Delta	1.76 KB<br>
# MAGIC Parquet	1.95 KB<br>

# COMMAND ----------

# MAGIC %md
# MAGIC ###15. Try to do permutation and combination of performing Schema Migration & Data Conversion operations like...
# MAGIC 1. Read any one of the above orc data in a dataframe and write it to dbfs in a parquet format
# MAGIC 2. Read any one of the above parquet data in a dataframe and write it to dbfs in a delta format
# MAGIC 3. Read any one of the above delta data in a dataframe and write it to dbfs in a xml format
# MAGIC 4. Read any one of the above delta table in a dataframe and write it to dbfs in a json format
# MAGIC 5. Read any one of the above delta table in a dataframe and write it to another table

# COMMAND ----------

#Read any one of the above orc data in a dataframe and write it to dbfs in a parquet format
df = spark.read.orc("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/customer_orc/")
df.write.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/orc_customer_parquet")


# COMMAND ----------


#Read any one of the above parquet data in a dataframe and write it to dbfs in a delta format
df = spark.read.parquet("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/orc_customer_parquet/",header=True)
df = df.toDF(
    "customer_id",
    "name",
    "age",
    "city",
    "payment")
df.write.format("delta").save("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/parquet_customer_delta")
     

# COMMAND ----------

#Read any one of the above delta data in a dataframe and write it to dbfs in a xml format
df = spark.read.format("delta").load("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/parquet_customer_delta/")
df.write.xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/delta_to_xml",rowTag="cust")
     

# COMMAND ----------


display(spark.sql("select * from telecom_catalog_assign.landing_zone.customer_table"))

# COMMAND ----------


# Read any one of the above delta table in a dataframe and write it to dbfs in a json format
df = spark.read.table("telecom_catalog_assign.landing_zone.customer_table")
df.write.json("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/deltatable_to_json")

# COMMAND ----------

#Read any one of the above delta table in a dataframe and write it to another table
df = spark.read.table("telecom_catalog_assign.landing_zone.usage_table")
df.write.mode("overwrite").xml("/Volumes/telecom_catalog_assign/landing_zone/landing_vol/customer/deltatable_to_xml",rowTag="custinfo",rootTag="cust")
     

# COMMAND ----------


display(spark.sql("select * from telecom_catalog_assign.landing_zone.usage_table"))