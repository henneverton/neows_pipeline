# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: limpeza, tipagem e explode
# MAGIC Transforma os arrays do JSON em **uma linha por cidade/hora**, com tipos corretos e sem duplicatas (MERGE idempotente).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql.types import *

hourly_schema = StructType([
    StructField("time", ArrayType(StringType())),
    StructField("temperature_2m", ArrayType(DoubleType())),
    StructField("relative_humidity_2m", ArrayType(DoubleType())),
    StructField("precipitation", ArrayType(DoubleType())),
    StructField("wind_speed_10m", ArrayType(DoubleType())),
])
json_schema = StructType([StructField("hourly", hourly_schema)])

bronze = spark.table(BRONZE_TABLE)

# COMMAND ----------

parsed = (
    bronze
    .withColumn("j", F.from_json("raw_json", json_schema))
    .select(
        "city", "latitude", "longitude", "ingestion_ts",
        F.arrays_zip(
            "j.hourly.time",
            "j.hourly.temperature_2m",
            "j.hourly.relative_humidity_2m",
            "j.hourly.precipitation",
            "j.hourly.wind_speed_10m",
        ).alias("z"),
    )
    .select("city", "latitude", "longitude", "ingestion_ts", F.explode("z").alias("h"))
    .select(
        "city", "latitude", "longitude", "ingestion_ts",
        F.to_timestamp("h.time").alias("observation_ts"),
        F.col("h.temperature_2m").alias("temperature_c"),
        F.col("h.relative_humidity_2m").alias("humidity_pct"),
        F.col("h.precipitation").alias("precipitation_mm"),
        F.col("h.wind_speed_10m").alias("wind_speed_kmh"),
    )
)

# Qualidade: remove horas sem timestamp e valores fisicamente implausíveis
clean = (
    parsed
    .filter(F.col("observation_ts").isNotNull())
    .filter(F.col("temperature_c").between(-60, 60) | F.col("temperature_c").isNull())
    .filter(F.col("humidity_pct").between(0, 100) | F.col("humidity_pct").isNull())
    .filter((F.col("precipitation_mm") >= 0) | F.col("precipitation_mm").isNull())
)

# Dedup: mantém a ingestão mais recente por cidade/hora
w = Window.partitionBy("city", "observation_ts").orderBy(F.desc("ingestion_ts"))
dedup = (
    clean.withColumn("rn", F.row_number().over(w))
    .filter("rn = 1").drop("rn")
    .withColumn("observation_date", F.to_date("observation_ts"))
    .withColumn("silver_processed_ts", F.current_timestamp())
)

# COMMAND ----------

if not spark.catalog.tableExists(SILVER_TABLE):
    dedup.write.format("delta").partitionBy("observation_date").saveAsTable(SILVER_TABLE)
else:
    dedup.createOrReplaceTempView("silver_updates")
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} t
        USING silver_updates s
          ON t.city = s.city AND t.observation_ts = s.observation_ts
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

display(spark.table(SILVER_TABLE).orderBy(F.desc("observation_ts")).limit(20))
