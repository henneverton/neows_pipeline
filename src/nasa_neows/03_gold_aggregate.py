# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold: indicadores de asteroides
# MAGIC - `gold_neo_daily`: aproximações por dia
# MAGIC - `gold_neo_monthly`: resumo mensal com variação vs. mês anterior
# MAGIC - `gold_neo_closest_approaches`: ranking das passagens mais próximas da Terra

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window

silver = spark.table(SILVER_TABLE).filter("orbiting_body = 'Earth'")

daily = (
    silver.groupBy("approach_date")
    .agg(
        F.countDistinct("neo_id").alias("asteroids_count"),
        F.sum(F.col("is_hazardous").cast("int")).alias("hazardous_count"),
        F.round(F.max("velocity_km_s"), 2).alias("max_velocity_km_s"),
        F.round(F.avg("velocity_km_s"), 2).alias("avg_velocity_km_s"),
        F.round(F.min("miss_distance_lunar"), 2).alias("closest_miss_lunar"),
        F.round(F.max("diameter_max_m"), 1).alias("largest_diameter_m"),
    )
)
daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_DAILY_TABLE)

# COMMAND ----------

monthly = (
    spark.table(GOLD_DAILY_TABLE)
    .withColumn("month", F.date_trunc("month", "approach_date").cast("date"))
    .groupBy("month")
    .agg(
        F.sum("asteroids_count").alias("asteroids_count"),
        F.sum("hazardous_count").alias("hazardous_count"),
        F.max("max_velocity_km_s").alias("max_velocity_km_s"),
        F.min("closest_miss_lunar").alias("closest_miss_lunar"),
        F.max("largest_diameter_m").alias("largest_diameter_m"),
    )
    .withColumn("hazardous_pct", F.round(100 * F.col("hazardous_count") / F.col("asteroids_count"), 2))
    .withColumn("prev_month_count", F.lag("asteroids_count").over(Window.orderBy("month")))
    .withColumn(
        "mom_change_pct",
        F.round(100 * (F.col("asteroids_count") - F.col("prev_month_count")) / F.col("prev_month_count"), 2),
    )
)
monthly.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_MONTHLY_TABLE)

# COMMAND ----------

closest = (
    silver
    .withColumn("rank_closest", F.dense_rank().over(Window.orderBy("miss_distance_km")))
    .filter("rank_closest <= 50")
    .select("rank_closest", "neo_name", "approach_date", "miss_distance_km", "miss_distance_lunar",
            "velocity_km_s", "diameter_avg_m", "is_hazardous", "jpl_url")
    .orderBy("rank_closest")
)
closest.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_CLOSEST_TABLE)

# COMMAND ----------

display(spark.table(GOLD_MONTHLY_TABLE).orderBy("month"))
