# Databricks notebook source
from pyspark.sql import functions as F

bronze = spark.table("workspace.default.bronze_weather")

typed = bronze.select(
    "city",
    F.expr("try_cast(time AS timestamp)").alias("weather_time"),
    F.expr("try_cast(temperature_2m AS double)").alias("temperature_c"),
    F.expr("try_cast(precipitation AS double)").alias("rain_mm"),
    "source_file",
)

rule = F.expr("""
    city IS NOT NULL
    AND weather_time IS NOT NULL
    AND temperature_c BETWEEN -60 AND 60
    AND rain_mm >= 0
""")
checked = typed.withColumn("is_good", F.coalesce(rule, F.lit(False)))

good = (
    checked.filter("is_good")
    .drop("is_good")
    .dropDuplicates(["city", "weather_time"])
)
bad = checked.filter("NOT is_good").drop("is_good")

good.createOrReplaceTempView("new_rows")

result = spark.sql("""
    MERGE INTO workspace.default.silver_weather AS old
    USING new_rows AS new
    ON old.city = new.city AND old.weather_time = new.weather_time
    WHEN MATCHED AND (old.temperature_c <> new.temperature_c
                      OR old.rain_mm <> new.rain_mm) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)

bad.write.mode("overwrite").saveAsTable("workspace.default.silver_weather_rejected")

# COMMAND ----------

silver = spark.table("workspace.default.silver_weather")
silver.printSchema()
print("Good:", silver.count())
print("Rejected:", spark.table("workspace.default.silver_weather_rejected").count())
display(silver.limit(5))