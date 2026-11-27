# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType
from pyspark.sql import Row

# COMMAND ----------

catalogname = "thanush_project"

# COMMAND ----------

df_products = spark.table(f"{catalogname}.silver.slv_products")
df_brands = spark.table(f"{catalogname}.silver.slv_brands")
df_category = spark.table(f"{catalogname}.silver.slv_category")

# COMMAND ----------

df_products.createOrReplaceTempView("v_products")
df_brands.createOrReplaceTempView("v_brands")
df_category.createOrReplaceTempView("v_category")

# COMMAND ----------

display(spark.sql("select * from v_products limit 5"))