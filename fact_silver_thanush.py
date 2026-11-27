# Databricks notebook source
from pyspark.sql.types import StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F

# COMMAND ----------

catalogname = "thanush_project"
df_bronze = spark.read.table(f"{catalogname}.bronze.brz_orders")
df_bronze.show(10)

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

df = df_bronze.dropDuplicates(["order_id","item_seq"])
df = df.withColumn("quantity",F.col("quantity").cast("string"))
df.printSchema()

# COMMAND ----------

df = df.withColumn(
    "quantity",
    F.when(F.col("quantity") == "Two", 2).otherwise(F.col("quantity")).cast("int")
)
df.show(10)



# COMMAND ----------

df = df.withColumn("unit_price",F.regexp_replace("unit_price","[$]","").cast("double"))
df.show(10)

# COMMAND ----------

df = df.withColumn("discount_pct",F.regexp_replace("discount_pct","%",""))
df = df.withColumn("coupon_code", F.lower(F.trim(F.col("coupon_code"))))
df.show()
                   

# COMMAND ----------

correct_spelling = {
    "web" : "website",
    "app" : "Mobile"
}
df = df.replace(to_replace = correct_spelling,subset=["channel"])
display(df)




# COMMAND ----------

df.show(15)

# COMMAND ----------

 #Transformation: datatype conversions
# 1) Convert dt (string → date)
df = df.withColumn(
    "dt",
    F.to_date("dt", "yyyy-MM-dd")     
)

# 2) Convert order_ts (string → timestamp)
df = df.withColumn(
    "order_ts",
    F.coalesce(
        F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"),  # matches 2025-08-01 22:53:52
        F.to_timestamp("order_ts", "dd-MM-yyyy HH:mm")      # fallback for 01-08-2025 22:53
    )
)


# 3) Convert item_seq (string → integer)
df = df.withColumn(
    "item_seq",
    F.col("item_seq").cast("int")
)

# 4) Convert tax_amount (string → double, strip non-numeric characters)
df = df.withColumn(
    "tax_amount",
    F.regexp_replace("tax_amount", r"[^0-9.\-]", "").cast("double")
)


#Transformation : Add processed time 
df = df.withColumn(
    "processed_time", F.current_timestamp()
)

# COMMAND ----------

# Write raw data to the silver layer (catalog: ecommerce, schema: silver, table: slv_brands)
df.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalogname}.silver.slv_order_items")