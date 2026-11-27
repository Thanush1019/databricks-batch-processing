# Databricks notebook source
import pyspark.sql.functions as F
import pyspark.sql.types as T 

catalogname = "thanush_project"

# COMMAND ----------

df_bronze = spark.read.table(f'{catalogname}.bronze.brz_brands')
df_bronze.show(10)

# COMMAND ----------

df_silver = df_bronze.withColumn("brand_name",F.trim(F.col("brand_name")))
df_silver.show(15)

# COMMAND ----------

df_silver = df_silver.withColumn("brand_code",F.regexp_replace(F.col("brand_code"),r'[^A-Za-z0-9]',''))
df_silver.show(10)

# COMMAND ----------

df_silver.select("category_code").distinct().show()

# COMMAND ----------

anomalies = {
    "GROCERY":"GRCY",
    "BOOKS":"BKS",
    "TOYS":"TOY"
}
df_silver = df_silver.replace(to_replace=anomalies,subset=["category_code"])
df_silver.select("category_code").distinct().show()

# COMMAND ----------

df_silver = df_silver.write.mode("overwrite").option("mergeSchema","true").saveAsTable(f'{catalogname}.silver.slv_brands')

# COMMAND ----------

df_bronze = spark.read.table(f"{catalogname}.bronze.brz_catogery")
df_bronze.show(10)


# COMMAND ----------

df_duplicates = df_bronze.groupBy("category_code").count().filter(F.col("count")> 1)
df_duplicates.show()

# COMMAND ----------

df_silver = df_bronze.dropDuplicates(["category_code"])
df_silver.show()

# COMMAND ----------

df_silver = df_silver.withColumn("category_code",F.upper(F.col("category_code")))
df_silver.show()

# COMMAND ----------

df_silver.write.mode("overwrite").option("mergeSchema", True).saveAsTable(f"{catalogname}.silver.slv_category")

# COMMAND ----------

# MAGIC %md
# MAGIC # PRODUCTS

# COMMAND ----------

df_bronze = spark.read.table(f"{catalogname}.bronze.brz_products")
df_count = df_bronze.count()
df_col = len(df_bronze.columns)
print(df_count,df_col)

# COMMAND ----------

df_silver = df_bronze.withColumn("weight_grams",F.regexp_replace(F.col("weight_grams"),"g","").cast("int"))
df_silver.select("weight_grams","length_cm").show(10)


# COMMAND ----------

df_silver.select("length_cm").show(3)

# COMMAND ----------

df_silver = df_silver.withColumn(
    "length_cm",
    F.regexp_replace(F.col("length_cm"), ",", ".").cast("double")
)

df_silver.select("length_cm").show(5)

# COMMAND ----------

df_silver = df_silver.withColumn("category_code", F.upper(F.col("category_code")))\
    .withColumn('brand_code',F.upper(F.col("brand_code")))
df_silver.select("category_code","brand_code").show(5)    

# COMMAND ----------

df_silver.select("material").distinct().show()


# COMMAND ----------

wrong_spellings = {
    "Coton" : "Cotton",
    "Alumium" : "Aluminum",
    "Ruber" : "Rubber"
}
df_silver.replace(to_replace = wrong_spellings, subset = "material")
df_silver.select("material").distinct().show()

# COMMAND ----------

df_silver = df_silver.withColumn(
    "rating_count",
    F.regexp_replace("rating_count", r"^-.*", "0").cast("int")
)
df_silver.select("rating_count").show(5)

# COMMAND ----------


df_silver.select(
    "weight_grams",
    "length_cm",
    "category_code",
    "brand_code",
    "material",
    "rating_count"
).show(10, truncate=False)

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

df_silver.write.mode("overwrite").option("mergeSchema",True).saveAsTable(f"{catalogname}.silver.slv_products")

# COMMAND ----------

df_bronze = spark.read.table(f"{catalogname}.bronze.brz_customers")
row_count,column_count = df_bronze.count(),len(df_bronze.columns)
print("row_count:", row_count)
print("column_count:", column_count)


# COMMAND ----------

null_value = df_bronze.select("customer_id").filter(F.col("customer_id").isNull()).count()


# COMMAND ----------

df_bronze.filter(F.col("customer_id").isNull()).show(3)

# COMMAND ----------

#Droping the null values
df_silver = df_bronze.dropna(subset=["customer_id"])
row_count = df_silver.count()
print("after the null the values detuction:", row_count)

# COMMAND ----------

df_silver.filter(F.col("phone").isNull()).count()

# COMMAND ----------

df_silver = df_silver.fillna("Not Available", subset=["phone"])


# COMMAND ----------

df_silver.show(10)
df_silver.printSchema()
df_bronze.printSchema()

# COMMAND ----------

df_silver.write.mode("overwrite").option("mergeSchema", True).saveAsTable(f"{catalogname}.silver.slv_customers")

# COMMAND ----------

df_bronze = spark.read.table(f"{catalogname}.bronze.brz_calendar")
df_bronze.printSchema()

# COMMAND ----------

df_silver = df_bronze.withColumn("date", F.to_date(F.col("date"),"dd-MM-yyyy"))
df_silver.printSchema()

# COMMAND ----------

df_silver = df_silver.withColumn("day_name", F.initcap(F.col("day_name")))
df_silver.show(10)


# COMMAND ----------

#Lets find the duplicates of date col
df_silver.groupBy("date").count().filter(F.col("count") > 1).show()





# COMMAND ----------

df_silver = df_silver.dropDuplicates(["date"])
df_silver.show()


# COMMAND ----------

df_silver = df_silver.withColumn("week_of_year", F.abs(F.col("week_of_year")))
df_silver.show()

# COMMAND ----------

df_silver = df_silver.withColumn("quarter",F.concat(F.lit("Q"),
                                                    F.col("quarter"),
                                                    F.lit("-"),
                                                    F.col("year")))
df_silver.show(15)      
                                              

# COMMAND ----------

df_silver = df_silver.withColumn(
    "week_of_year",
    F.regexp_replace(
        F.col("week_of_year"),
        r"^(?:Week)*(\d+).*",
        r"Week$1"
    )
)

df_silver = df_silver.withColumn(
    "week_of_year",
    F.concat(
        F.col("week_of_year"),
        F.lit("-"),
        F.col("year")
    )
)

df_silver.select("week_of_year").show(10, False)

# COMMAND ----------

# Extract the original week number
df_silver = df_silver.withColumn(
    "week_number",
    F.regexp_extract(F.col("week_of_year"), r"^(?:Week)*(\d{1,2})", 1)
)

# Rebuild the week_of_year column
df_silver = df_silver.withColumn(
    "week_of_year",
    F.concat(
        F.lit("Week"),
        F.col("week_number"),
        F.lit("-"),
        F.col("year").cast("string")
    )
)

# Remove the temporary column
df_silver = df_silver.drop("week_number")

# Verify
df_silver.show(10, False)

# COMMAND ----------

df_silver = df_silver.withColumnRenamed("week_of_year","week")

# COMMAND ----------

df_silver.write.mode("overwrite").option("mergeSchema","true").saveAsTable(f"{catalogname}.silver.slv_calendar")

# COMMAND ----------

# Extract quarter number
df_silver = df_silver.withColumn(
    "quarter_number",
    F.regexp_extract(F.col("quarter"), r"Q+([1-4])", 1)
)

# Rebuild quarter column
df_silver = df_silver.withColumn(
    "quarter",
    F.concat(
        F.lit("Q"),
        F.col("quarter_number"),
        F.lit("-"),
        F.col("year").cast("string")
    )
)

# Remove temporary column
df_silver = df_silver.drop("quarter_number")

# Verify
df_silver.select("quarter").show(10, False)



# COMMAND ----------

df_silver = spark.read.table(f"{catalogname}.silver.slv_calendar")
df_silver.show()


# COMMAND ----------

df_silver.write.mode("overwrite").option("mergeSchema","true").option("overwriteSchema","true").saveAsTable(f"{catalogname}.silver.slv_calendar")