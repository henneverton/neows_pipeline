# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuração
# MAGIC Parâmetros compartilhados pelos notebooks Bronze, Silver e Gold.

# COMMAND ----------

# Catálogo vem do parâmetro "catalog" do job (definido no databricks.yml); padrão: workspace
dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "open_meteo"

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_weather_raw"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_weather_hourly"
GOLD_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.gold_weather_daily"
GOLD_MONTHLY_TABLE = f"{CATALOG}.{SCHEMA}.gold_weather_monthly"

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]

CITIES = [
    {"city": "São Paulo",      "latitude": -23.55, "longitude": -46.63},
    {"city": "Rio de Janeiro", "latitude": -22.91, "longitude": -43.17},
    {"city": "Belo Horizonte", "latitude": -19.92, "longitude": -43.94},
    {"city": "Curitiba",       "latitude": -25.43, "longitude": -49.27},
    {"city": "Salvador",       "latitude": -12.97, "longitude": -38.50},
]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
