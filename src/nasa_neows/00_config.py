# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuração (NASA NeoWs - asteroides próximos da Terra)

# COMMAND ----------

# Catálogo vem do parâmetro "catalog" do job (definido no databricks.yml); padrão: workspace
dbutils.widgets.text("catalog", "workspace")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "nasa_neo"

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_neo_feed_raw"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_neo_approaches"
GOLD_DAILY_TABLE = f"{CATALOG}.{SCHEMA}.gold_neo_daily"
GOLD_MONTHLY_TABLE = f"{CATALOG}.{SCHEMA}.gold_neo_monthly"
GOLD_CLOSEST_TABLE = f"{CATALOG}.{SCHEMA}.gold_neo_closest_approaches"

FEED_URL = "https://api.nasa.gov/neo/rest/v1/feed"
MAX_WINDOW_DAYS = 7       # limite da API por requisição

# Chave: prefira um secret scope. Gere a sua em https://api.nasa.gov (grátis).
# databricks secrets: scope "nasa", key "api_key". Sem secret, usa DEMO_KEY (limite baixo: ~30 req/hora por IP).
try:
    API_KEY = dbutils.secrets.get(scope="nasa", key="api_key")
except Exception:
    API_KEY = "DEMO_KEY"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
