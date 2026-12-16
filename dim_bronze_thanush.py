# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType, FloatType
import pyspark.sql.functions as F
from datetime import datetime  
import os
  
# COMMAND ----------

catalogname = "thanush_project"

# COMMAND ----------

archive_date = datetime.now().strftime("%Y-%m-%d")
print("archive_date :",archive_date)

# COMMAND ----------

#defining schema for the data file by using struct type 
brand_schema = StructType([
    StructField("brand_code", StringType(), True),
    StructField("brand_name", StringType(), True),
    StructField("category_code", StringType(), True)
])
print(brand_schema)

# COMMAND ----------

raw_data_path = "/Volumes/thanush_project/dump_ground/raw_files/brands/brands.csv"
df = spark.read.option("header",True).schema(brand_schema).option("delimiter",",").csv(raw_data_path)
df = df.withColumn("_source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

display(df)

# COMMAND ----------

archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/"
print("archive_base_path : ",archive_base_path)

try:
    # Write to Bronze Delta Table
    (
        # --> .mode("overwrite") : Deletes/replaces existing data and writes only the new data.For, 
        # --> .mode("append")    : Adds new records to the existing table/files. Existing data remains.
        df.write
              .format("delta")
              .mode("overwrite")
              .option("mergeSchema", "true")
              .saveAsTable(f"{catalogname}.bronze.brz_brands")
    )

    # Create archive folder
   
    dbutils.fs.mkdirs(archive_base_path)

    # Get all processed source files
    source_files = (
        df.select("_source_file")
          .distinct()
          .collect()
    )
    print("source_files : ",source_files)
    # Archive each file
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)
        print("file_name : ",file_name)

        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file, destination_file)

        print(f"Archived: {source_file} -> {destination_file}")

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC now we are doing for catogery data

# COMMAND ----------

catogery_schema = StructType([
    StructField("category_code",StringType(), True),
    StructField("category_name", StringType(), True)
])

raw_path_data = "/Volumes/thanush_project/dump_ground/raw_files/category/*.csv"
df_raw = spark.read.csv(raw_path_data, header = True , schema = catogery_schema, sep=",")
df_raw = df_raw.withColumn("_ingested_at", F.current_timestamp()).withColumn("_source_file", F.col("_metadata.file_path"))

display(df_raw)

# COMMAND ----------

archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/catogery"
print("ekkada padudhi:",archive_base_path )
try :
    (df_raw.write.mode("overwrite")
     .option("mergeSchema", True)
     .saveAsTable(f"{catalogname}.bronze.brz_catogery"))
    dbutils.fs.mkdirs(archive_base_path)

    source_file = (
        df_raw.select("_source_file")
              .distinct()
              .collect()
    )
    print("source_file : ",source_file)
    for row in source_file:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)

        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file,destination_file)
    print("deltla load completed and archive as well ")
except Exception as e:
    print("pipline failed", e)
    raise

    

# COMMAND ----------

# MAGIC %md
# MAGIC NOW lets drag products data 

# COMMAND ----------

products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("sku", StringType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand_code", StringType(), True),
    StructField("color", StringType(), True),
    StructField("size", StringType(), True),
    StructField("material", StringType(), True),
    StructField("weight_grams", StringType(), True),  #datatype is string due to incoming data contain anamolies
    StructField("length_cm", StringType(), True),     #datatype is string due to incoming data contain anamolies
    StructField("width_cm", FloatType(), True),
    StructField("height_cm", FloatType(), True),
    StructField("rating_count", IntegerType(), True),
    
])

raw_data_path = "/Volumes/thanush_project/dump_ground/raw_files/products/*.csv"

df = spark.read.option("header",True).schema(products_schema).option("delimiter",",").csv(raw_data_path)
df = df.withColumn("_source_file",F.col("_metadata.file_path")).withColumn("ingested_at",F.current_timestamp())

display(df)


# COMMAND ----------

archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/proucts/"
print(
    "archive_base_path : ",archive_base_path
)
try :
    (
        df.write.format("delta").mode("overwrite") \
         .option("mergeSchema", "true") \
         .saveAsTable(f"{catalogname}.bronze.brz_product")
    )

    dbutils.fs.mkdirs(archive_base_path)

    source_files = (
        df.select("_source_file").distinct().collect()
    )
    print("source_files : ",source_files)
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)
        print("file_name :",file_name)

        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file,destination_file)
        print(f"Archived: {source_file} -> {destination_file}")
    print("Delta load and file archival completed successfully.")
except Exception as e:
    print(f"Pipeline failed: {type(e).__name__}: {e}")
    raise

# COMMAND ----------

display(dbutils.fs.ls("dbfs:/Volumes/thanush_project/dump_ground/"))
display(dbutils.fs.ls("dbfs:/Volumes/thanush_project/dump_ground/raw_files/"))

# COMMAND ----------

# MAGIC %md
# MAGIC # **CUSTOMERS**

# COMMAND ----------

customers_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("phone", StringType(), True),
    StructField("country_code", StringType(), True),
    StructField("country", StringType(), True),
    StructField("state", StringType(), True)
])

# Load data using the schema defined
raw_data_path ="/Volumes/thanush_project/dump_ground/raw_files/customers/*.csv"

df_raw = spark.read.option("header", "true").option("delimiter", ",").schema(customers_schema).csv(raw_data_path) \
    .withColumn("_source_file", F.col("_metadata.file_path")) \
    .withColumn("ingest_timestamp", F.current_timestamp())

# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_customers) 
archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/customers/"
print("archive_base_path : ",archive_base_path)
try:
    # Write to Bronze Delta Table
    (
        df_raw.write
              .format("delta")
              .mode("overwrite")
              .option("mergeSchema", "true")
              .saveAsTable(f"{catalogname}.bronze.brz_customers")
    )

    # Create archive folder
    dbutils.fs.mkdirs(archive_base_path)

    # Get all processed source files
    source_files = (
        df_raw.select("_source_file")
              .distinct()
              .collect()
    )
    print("source_files : ",source_files)
    # Archive each file
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)
        print("file_name : ",file_name)

        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file, destination_file)

        print(f"Archived: {source_file} -> {destination_file}")

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise  

# COMMAND ----------

# MAGIC %md
# MAGIC # **DATE**

# COMMAND ----------

date_schema = StructType([
    StructField("date", StringType(), True),           # Raw date in string format
    StructField("year", IntegerType(), True),          # Year
    StructField("day_name", StringType(), True),       # Day name (can be mixed case)
    StructField("quarter", IntegerType(), True),       # Quarter
    StructField("week_of_year", IntegerType(), True),  # Week of year (can be negative)
])

# Load data using the schema defined
raw_data_path = f"/Volumes/thanush_project/dump_ground/raw_files/date/*.csv" 

df_raw = spark.read.option("header", "true").option("delimiter", ",").schema(date_schema).csv(raw_data_path)

# Add metadata columns
df_raw = df_raw.withColumn("_ingested_at", F.current_timestamp()) \
               .withColumn("_source_file", F.col("_metadata.file_path"))

# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_calendar) 
archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/date/"
print("archive_base_path : ",archive_base_path)

try:
    # Write to Bronze Delta Table
    (
        df_raw.write
              .format("delta")
              .mode("overwrite")
              .option("mergeSchema", "true")
              .saveAsTable(f"{catalogname}.bronze.brz_calendar")
    )

    # Create archive folder
    dbutils.fs.mkdirs(archive_base_path)

    # Get all processed source files
    source_files = (
        df_raw.select("_source_file")
              .distinct()
              .collect()
    )
    print("source_files : ",source_files)
    # Archive each file
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)

        destination_file = f"{archive_base_path}{file_name}"
        
        dbutils.fs.mv(source_file, destination_file)

        print(f"Archived: {source_file} -> {destination_file}")

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise
            

# COMMAND ----------

# MAGIC %md
# MAGIC # **PRODUCTS**

# COMMAND ----------

products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("sku", StringType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand_code", StringType(), True),
    StructField("color", StringType(), True),
    StructField("size", StringType(), True),
    StructField("material", StringType(), True),
    StructField("weight_grams", StringType(), True),  #datatype is string due to incoming data contain anamolies
    StructField("length_cm", StringType(), True),     #datatype is string due to incoming data contain anamolies
    StructField("width_cm", FloatType(), True),
    StructField("height_cm", FloatType(), True),
    StructField("rating_count", IntegerType(), True),
    StructField("file_name", StringType(), False),
    StructField("ingest_timestamp", TimestampType(), False)
])

# Load data using the schema defined
raw_data_path = "/Volumes/thanush_project/dump_ground/raw_files/products/*.csv"

df = spark.read.option("header", "true").option("delimiter", ",").schema(products_schema).csv(raw_data_path) \
    .withColumn("_source_file", F.col("_metadata.file_path")) \
    .withColumn("ingest_timestamp", F.current_timestamp())

# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_products)
archive_base_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/products/"
print("archive_base_path : ",archive_base_path)
try:
    # Write to Bronze Delta Table
    (
        df.write
          .format("delta")
          .mode("overwrite")
          .option("mergeSchema", "true")
          .saveAsTable(f"{catalogname}.bronze.brz_products")
    )

    # Create archive folder
    dbutils.fs.mkdirs(archive_base_path)

    # Get all processed source files
    source_files = (
        df.select("_source_file")
          .distinct()
          .collect()
    )
    print("source_files : ",source_files)
    # Archive each file
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)
        print("file_name : ",file_name)

        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file, destination_file)

        print(f"Archived: {source_file} -> {destination_file}")

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise  
