# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze: ingestão bruta da NeoWs
# MAGIC A API aceita no máximo 7 dias por chamada, então o período é quebrado em janelas.
# MAGIC Guarda o JSON **sem transformar**, uma linha por janela. Append-only.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import time
import requests
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("start_date", str(date.today() - timedelta(days=30)))
dbutils.widgets.text("end_date", str(date.today()))
start = date.fromisoformat(dbutils.widgets.get("start_date"))
end = date.fromisoformat(dbutils.widgets.get("end_date"))

def windows(start: date, end: date, size: int):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=size - 1), end)
        cur += timedelta(days=size)

# COMMAND ----------

def fetch_window(w_start: date, w_end: date) -> dict:
    params = {"start_date": w_start.isoformat(), "end_date": w_end.isoformat(), "api_key": API_KEY}
    for attempt in range(3):
        resp = requests.get(FEED_URL, params=params, timeout=60)
        if resp.status_code == 429:           # rate limit: espera e tenta de novo
            time.sleep(30 * (attempt + 1))
            continue
        resp.raise_for_status()
        break
    else:
        raise RuntimeError("Rate limit da NASA persistente. Use uma API key própria.")
    return {
        "start_date": w_start.isoformat(),
        "end_date": w_end.isoformat(),
        # não grava a api_key na URL de origem
        "source_url": f"{FEED_URL}?start_date={w_start}&end_date={w_end}",
        "raw_json": resp.text,
    }

rows = [fetch_window(a, b) for a, b in windows(start, end, MAX_WINDOW_DAYS)]

schema = StructType([StructField(n, StringType()) for n in ("start_date", "end_date", "source_url", "raw_json")])

df = (
    spark.createDataFrame(rows, schema)
    .withColumn("ingestion_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(f"{start}_{end}"))
)

# COMMAND ----------

df.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)
print(f"{df.count()} janelas gravadas em {BRONZE_TABLE}")

# COMMAND ----------

display(spark.table(BRONZE_TABLE).orderBy(F.desc("ingestion_ts")).limit(10))
