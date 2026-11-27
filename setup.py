# Databricks notebook source
# MAGIC %sql
# MAGIC create catalog if not exists Thanush_project;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog thanush_project

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema if not exists thanush_project.bronze;
# MAGIC create schema if not exists thanush_project.silver;
# MAGIC create schema if not exists thanush_project.gold;