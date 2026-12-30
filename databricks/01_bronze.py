# Databricks notebook source
df = spark.read.csv("/Volumes/workspace/default/raw_weather/", header=True)
print(df.count())
display(df.limit(5))

# COMMAND ----------

from pyspark.sql import functions as F

path = "/Volumes/workspace/default/raw_weather/"

bronze = spark.read.csv(path, header=True).select(
    "*",
    F.col("_metadata.file_name").alias("source_file"),
    F.current_timestamp().alias("ingested_at"),
)

bronze.write.mode("overwrite").saveAsTable("workspace.default.bronze_weather")

# COMMAND ----------

table = spark.table("workspace.default.bronze_weather")
table.printSchema()
display(table.groupBy("source_file").count())