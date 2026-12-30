# Databricks notebook source
from pyspark.sql import functions as F

silver = spark.table("workspace.default.silver_weather")
rejected = spark.table("workspace.default.silver_weather_rejected")

total = silver.count()
bad_rows = rejected.count()
duplicates = total - silver.select("city", "weather_time").distinct().count()
incomplete_days = (
    silver.groupBy("city", F.to_date("weather_time").alias("date"))
    .count()
    .filter(F.col("count") != 24)
    .count()
)

daily = silver.groupBy("city", F.to_date("weather_time").alias("date")).agg(
    F.avg("temperature_c").alias("day_temp")
)
normal = silver.groupBy("city", F.month("weather_time").alias("month")).agg(
    F.avg("temperature_c").alias("normal_temp")
)
unusual_days = (
    daily.withColumn("month", F.month("date"))
    .join(normal, ["city", "month"])
    .filter(F.abs(F.col("day_temp") - F.col("normal_temp")) > 20)
    .count()
)

results = [
    ("enough_rows", total >= 438240, f"{total} rows, expected at least 438240"),
    ("no_rejected_rows", bad_rows == 0, f"{bad_rows} rejected rows"),
    ("no_duplicates", duplicates == 0, f"{duplicates} duplicate rows"),
    ("complete_days", incomplete_days == 0, f"{incomplete_days} days without 24 hours"),
    ("normal_temperatures", unusual_days == 0, f"{unusual_days} days over 20C from normal"),
]

df = spark.createDataFrame(
    results, "check_name string, passed boolean, details string"
).withColumn("checked_at", F.current_timestamp())
df.write.mode("append").saveAsTable("workspace.default.quality_results")

for name, passed, details in results:
    print("PASS" if passed else "FAIL", "|", name, "|", details)

failed = [f"{name}: {details}" for name, passed, details in results if not passed]
if failed:
    raise ValueError("Quality checks failed: " + "; ".join(failed))