# Databricks notebook source
from pyspark.sql import functions as F

silver = spark.table("workspace.default.silver_weather")

daily = (
    silver.groupBy("city", F.to_date("weather_time").alias("date"))
    .agg(
        F.round(F.avg("temperature_c"), 1).alias("avg_temp_c"),
        F.min("temperature_c").alias("min_temp_c"),
        F.max("temperature_c").alias("max_temp_c"),
        F.round(F.sum("rain_mm"), 1).alias("total_rain_mm"),
        F.count("*").alias("hours_recorded"),
    )
)
daily.write.mode("overwrite").saveAsTable("workspace.default.gold_daily_weather")

monthly = (
    silver.groupBy("city", F.trunc("weather_time", "month").alias("month"))
    .agg(
        F.round(F.avg("temperature_c"), 1).alias("avg_temp_c"),
        F.round(F.sum("rain_mm"), 1).alias("total_rain_mm"),
    )
)
monthly.write.mode("overwrite").saveAsTable("workspace.default.gold_monthly_weather")

# COMMAND ----------

gold = spark.table("workspace.default.gold_daily_weather")
print("Daily rows:", gold.count())
print("Monthly rows:", spark.table("workspace.default.gold_monthly_weather").count())
print("Incomplete days:", gold.filter("hours_recorded <> 24").count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT city, ROUND(SUM(total_rain_mm) / 5) AS avg_rain_per_year_mm
# MAGIC FROM workspace.default.gold_monthly_weather
# MAGIC GROUP BY city
# MAGIC ORDER BY avg_rain_per_year_mm DESC
# MAGIC
# MAGIC
# MAGIC -- display(spark.sql("""
# MAGIC --     SELECT city, ROUND(SUM(total_rain_mm) / 5) AS avg_rain_per_year_mm
# MAGIC --     FROM workspace.default.gold_monthly_weather
# MAGIC --     GROUP BY city
# MAGIC --     ORDER BY avg_rain_per_year_mm DESC
# MAGIC -- """))

# COMMAND ----------

display(spark.sql("""
    SELECT city, ROUND(SUM(total_rain_mm) / 5) AS avg_rain_per_year_mm
    FROM workspace.default.gold_monthly_weather
    GROUP BY city
    ORDER BY avg_rain_per_year_mm DESC
"""))