# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F 
from datetime import datetime
import os 

# COMMAND ----------

catalogname = 'thanush_project'

# COMMAND ----------

archive_date = datetime.now().strftime("%Y-%m-%d")

# COMMAND ----------

# MAGIC %md
# MAGIC # now you will be assing the datatypes

# COMMAND ----------

order_items_schema = StructType([
    StructField("dt",                 StringType(), True),
    StructField("order_ts",           StringType(), True),
    StructField("customer_id",        StringType(), True),
    StructField("order_id",           StringType(), True),
    StructField("item_seq",           StringType(), True),
    StructField("product_id",         StringType(), True),
    StructField("quantity",           StringType(), True),
    StructField("unit_price_currency",StringType(), True),
    StructField("unit_price",         StringType(), True),
    StructField("discount_pct",       StringType(), True),
    StructField("tax_amount",         StringType(), True),
    StructField("channel",            StringType(), True),
    StructField("coupon_code",        StringType(), True),
])

# COMMAND ----------

raw_path = "/Volumes/thanush_project/dump_ground/raw_files/order_items/landing/*.csv"

df = spark.read.option("header", True).schema(order_items_schema).csv(raw_path)\
    .withColumn("source_file", F.col("_metadata.file_path"))\
    .withColumn("ingest_timestamp", F.current_timestamp())
display(df.limit(5))

# COMMAND ----------

archive_path = f"/Volumes/thanush_project/dump_ground/archivedailyfiles/{archive_date}/orders/"
print("archive_date:", archive_path)
try :
    df.write.mode("overwrite")\
        .format("delta")\
            .option("mergeSchema",True)\
                .saveAsTable(f"{catalogname}.bronze.brz_orders")

    
    # Create archive folder
    dbutils.fs.mkdirs(archive_path)

    # Get all processed source files
    source_files = (
        df.select("source_file")
          .distinct()
          .collect()
    )

    # Archive each file
    for row in source_files:
        source_file = row["source_file"]
        file_name = os.path.basename(source_file)
        destination_file = f"{archive_path}{file_name}"
        dbutils.fs.mv(source_file, destination_file)

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise            