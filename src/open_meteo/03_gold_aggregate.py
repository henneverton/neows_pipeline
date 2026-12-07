# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold: tabelas de negócio
# MAGIC - `gold_weather_daily`: métricas diárias por cidade
# MAGIC - `gold_weather_monthly`: métricas mensais por cidade, com ranking

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window

silver = spark.table(SILVER_TABLE)

daily = (
    silver.groupBy("city", "observation_date")
    .agg(
        F.round(F.avg("temperature_c"), 2).alias("temp_avg_c"),
        F.round(F.min("temperature_c"), 2).alias("temp_min_c"),
        F.round(F.max("temperature_c"), 2).alias("temp_max_c"),
        F.round(F.avg("humidity_pct"), 2).alias("humidity_avg_pct"),
        F.round(F.sum("precipitation_mm"), 2).alias("precipitation_total_mm"),
        F.round(F.max("wind_speed_kmh"), 2).alias("wind_max_kmh"),
        F.count("*").alias("hours_count"),
    )
    .withColumn("rained", F.col("precipitation_total_mm") >= 1.0)
)

daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_DAILY_TABLE)

# COMMAND ----------

monthly = (
    spark.table(GOLD_DAILY_TABLE)
    .withColumn("month", F.date_trunc("month", "observation_date").cast("date"))
    .groupBy("city", "month")
    .agg(
        F.round(F.avg("temp_avg_c"), 2).alias("temp_avg_c"),
        F.max("temp_max_c").alias("temp_max_c"),
        F.min("temp_min_c").alias("temp_min_c"),
        F.round(F.sum("precipitation_total_mm"), 2).alias("precipitation_total_mm"),
        F.sum(F.col("rained").cast("int")).alias("rainy_days"),
    )
    .withColumn(
        "rank_rainiest_in_month",
        F.dense_rank().over(Window.partitionBy("month").orderBy(F.desc("precipitation_total_mm"))),
    )
)

monthly.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_MONTHLY_TABLE)

# COMMAND ----------

display(spark.table(GOLD_MONTHLY_TABLE).orderBy("month", "rank_rainiest_in_month"))
