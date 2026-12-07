# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: ingestão bruta da Open-Meteo
# MAGIC Guarda o JSON **sem transformar**, com metadados de ingestão. Append-only.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import requests
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# A API de arquivo tem ~5 dias de atraso; por padrão pega os últimos 30 dias até D-5
dbutils.widgets.text("start_date", str(date.today() - timedelta(days=35)))
dbutils.widgets.text("end_date", str(date.today() - timedelta(days=5)))
start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")

# COMMAND ----------

def fetch_city(c: dict) -> dict:
    params = {
        "latitude": c["latitude"],
        "longitude": c["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "America/Sao_Paulo",
    }
    resp = requests.get(ARCHIVE_URL, params=params, timeout=60)
    resp.raise_for_status()
    return {
        "city": c["city"],
        "latitude": c["latitude"],
        "longitude": c["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "source_url": resp.url,
        "raw_json": resp.text,
    }

rows = [fetch_city(c) for c in CITIES]

schema = StructType([
    StructField("city", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("start_date", StringType()),
    StructField("end_date", StringType()),
    StructField("source_url", StringType()),
    StructField("raw_json", StringType()),
])

df = (
    spark.createDataFrame(rows, schema)
    .withColumn("ingestion_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(f"{start_date}_{end_date}"))
)

# COMMAND ----------

(df.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE))
print(f"{df.count()} registros gravados em {BRONZE_TABLE}")

# COMMAND ----------

display(spark.table(BRONZE_TABLE).orderBy(F.desc("ingestion_ts")).limit(10))
