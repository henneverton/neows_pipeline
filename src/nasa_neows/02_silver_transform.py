# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver: uma linha por aproximação (asteroide x data)
# MAGIC O JSON tem `near_earth_objects` como um **mapa data -> lista de asteroides**, e cada asteroide
# MAGIC tem uma lista de `close_approach_data`. São dois níveis de explode.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql.types import *

diam = StructType([
    StructField("estimated_diameter_min", DoubleType()),
    StructField("estimated_diameter_max", DoubleType()),
])
approach = StructType([
    StructField("close_approach_date", StringType()),
    StructField("close_approach_date_full", StringType()),
    StructField("epoch_date_close_approach", LongType()),
    StructField("relative_velocity", StructType([
        StructField("kilometers_per_second", StringType()),
        StructField("kilometers_per_hour", StringType()),
    ])),
    StructField("miss_distance", StructType([
        StructField("astronomical", StringType()),
        StructField("lunar", StringType()),
        StructField("kilometers", StringType()),
    ])),
    StructField("orbiting_body", StringType()),
])
neo = StructType([
    StructField("id", StringType()),
    StructField("name", StringType()),
    StructField("nasa_jpl_url", StringType()),
    StructField("absolute_magnitude_h", DoubleType()),
    StructField("is_potentially_hazardous_asteroid", BooleanType()),
    StructField("is_sentry_object", BooleanType()),
    StructField("estimated_diameter", StructType([StructField("meters", diam), StructField("kilometers", diam)])),
    StructField("close_approach_data", ArrayType(approach)),
])
json_schema = StructType([
    StructField("element_count", IntegerType()),
    StructField("near_earth_objects", MapType(StringType(), ArrayType(neo))),
])

# COMMAND ----------

parsed = (
    spark.table(BRONZE_TABLE)
    .withColumn("j", F.from_json("raw_json", json_schema))
    .select("ingestion_ts", F.explode("j.near_earth_objects").alias("feed_date", "neos"))
    .select("ingestion_ts", "feed_date", F.explode("neos").alias("n"))
    .select("ingestion_ts", "n.*", F.explode("n.close_approach_data").alias("a"))
    .select(
        F.col("id").alias("neo_id"),
        F.col("name").alias("neo_name"),
        F.col("nasa_jpl_url").alias("jpl_url"),
        F.col("absolute_magnitude_h"),
        F.col("is_potentially_hazardous_asteroid").alias("is_hazardous"),
        F.col("is_sentry_object"),
        F.col("estimated_diameter.meters.estimated_diameter_min").alias("diameter_min_m"),
        F.col("estimated_diameter.meters.estimated_diameter_max").alias("diameter_max_m"),
        F.to_date("a.close_approach_date").alias("approach_date"),
        (F.col("a.epoch_date_close_approach") / 1000).cast("timestamp").alias("approach_ts"),
        F.col("a.relative_velocity.kilometers_per_second").cast("double").alias("velocity_km_s"),
        F.col("a.relative_velocity.kilometers_per_hour").cast("double").alias("velocity_km_h"),
        F.col("a.miss_distance.kilometers").cast("double").alias("miss_distance_km"),
        F.col("a.miss_distance.lunar").cast("double").alias("miss_distance_lunar"),
        F.col("a.miss_distance.astronomical").cast("double").alias("miss_distance_au"),
        F.col("a.orbiting_body").alias("orbiting_body"),
        "ingestion_ts",
    )
)

# Qualidade: chave obrigatória e valores fisicamente plausíveis
clean = (
    parsed
    .filter(F.col("neo_id").isNotNull() & F.col("approach_date").isNotNull())
    .filter((F.col("velocity_km_s") > 0) | F.col("velocity_km_s").isNull())
    .filter((F.col("miss_distance_km") >= 0) | F.col("miss_distance_km").isNull())
    .filter((F.col("diameter_max_m") >= F.col("diameter_min_m")) | F.col("diameter_max_m").isNull())
)

# Dedup: o mesmo asteroide/aproximação pode vir em janelas sobrepostas; mantém a ingestão mais recente
w = Window.partitionBy("neo_id", "approach_date", "orbiting_body").orderBy(F.desc("ingestion_ts"))
dedup = (
    clean.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    .withColumn("diameter_avg_m", F.round((F.col("diameter_min_m") + F.col("diameter_max_m")) / 2, 2))
    .withColumn("silver_processed_ts", F.current_timestamp())
)

# COMMAND ----------

if not spark.catalog.tableExists(SILVER_TABLE):
    dedup.write.format("delta").saveAsTable(SILVER_TABLE)
else:
    dedup.createOrReplaceTempView("silver_updates")
    spark.sql(f"""
        MERGE INTO {SILVER_TABLE} t
        USING silver_updates s
          ON t.neo_id = s.neo_id AND t.approach_date = s.approach_date AND t.orbiting_body = s.orbiting_body
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

display(spark.table(SILVER_TABLE).orderBy(F.desc("approach_date")).limit(20))
