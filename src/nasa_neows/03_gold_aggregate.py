# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold_aggregate · da Silver para os indicadores de asteroides
# MAGIC
# MAGIC **neows_pipeline · NASA NeoWs (asteroides próximos da Terra) · camada Gold**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `top_n` (padrão 50): parâmetro da task, tamanho do ranking de passagens mais próximas |
# MAGIC | **Entra** | `neows.silver.neo_approaches` |
# MAGIC | **Sai** | `neows.gold.neo_daily` · 1 linha por dia |
# MAGIC | | `neows.gold.neo_monthly` · 1 linha por mês |
# MAGIC | | `neows.gold.neo_closest_approaches` · as `top_n` posições de passagens mais próximas |
# MAGIC | **Filtro** | só `orbiting_body = 'Earth'` e `qualidade_ok`: a Silver guarda tudo, o filtro mora aqui |
# MAGIC | **Regra** | recalculadas inteiras a cada execução, **direto da Silver**, com `COMMENT` e conferência no fim |
# MAGIC
# MAGIC A pergunta: **quantos asteroides passam perto da Terra, quantos são perigosos, quão rápido e quão perto.**
# MAGIC
# MAGIC | Tabela | Grão | Responde |
# MAGIC |---|---|---|
# MAGIC | `neo_daily` | dia | quantos passam, quantos perigosos, quão rápido e quão perto |
# MAGIC | `neo_monthly` | mês | o mesmo por mês, com % de perigosos e variação vs. mês anterior |
# MAGIC | `neo_closest_approaches` | aproximação | ranking das passagens mais próximas da Terra |
# MAGIC
# MAGIC **Por que recalcular inteira**, se a Silver faz de tudo para não reescrever? Porque a Gold é **pequena** e
# MAGIC **derivada**: tudo o que ela tem dá para refazer a partir da Silver, e o Delta guarda as versões anteriores mesmo assim.
# MAGIC **Por que direto da Silver**: Gold calculada a partir de outra Gold soma contagens que não podem ser somadas
# MAGIC (asteroides distintos por dia não somam asteroides distintos no mês).

# COMMAND ----------

SILVER_TABLE = "neows.silver.neo_approaches"
GOLD_DAILY_TABLE = "neows.gold.neo_daily"
GOLD_MONTHLY_TABLE = "neows.gold.neo_monthly"
GOLD_CLOSEST_TABLE = "neows.gold.neo_closest_approaches"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Escopo e gravação
# MAGIC O filtro de escopo é escrito **uma vez** e vale para as três tabelas. A função `save` junta as duas coisas que
# MAGIC toda Gold precisa: `overwrite` (com `overwriteSchema`, para a tabela acompanhar mudanças de coluna) e um
# MAGIC `COMMENT` que aparece no Catalog Explorer, dizendo de onde a tabela vem e como **não** usá-la.

# COMMAND ----------

from pyspark.sql import functions as F, Window

# Parâmetro da task (base_parameters no job): só a Gold lê, por isso não é parâmetro do Job.
dbutils.widgets.text("top_n", "50")
TOP_N = int(dbutils.widgets.get("top_n"))

silver =spark.table(SILVER_TABLE).filter("orbiting_body = 'Earth' AND qualidade_ok")

def save(df, table: str, comment: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Por dia
# MAGIC A chave da Silver é `(neo_id, approach_date, orbiting_body)`: num dia, cada asteroide aparece uma vez só com a
# MAGIC Terra, então aqui asteroides = aproximações.

# COMMAND ----------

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
save(daily, GOLD_DAILY_TABLE,
     "Aproximações de asteroides com a Terra por dia (UTC). Origem: neows.silver.neo_approaches, orbiting_body = Earth e qualidade_ok")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Por mês, direto da Silver
# MAGIC - `asteroids_count` conta asteroides **distintos** no mês; `approaches_count` conta aproximações. Um asteroide que
# MAGIC   passa duas vezes no mês conta 1 no primeiro e 2 no segundo.
# MAGIC - O job busca uma janela móvel de 30 dias, então o primeiro e o último mês podem estar incompletos.
# MAGIC   `month_complete` diz se todos os dias do mês têm dado, e `mom_change_pct` só é calculado entre dois meses
# MAGIC   completos e consecutivos. Variação contra mês incompleto é queda ou alta que não existe.

# COMMAND ----------

by_month = (
    silver
    .withColumn("month", F.date_trunc("month", "approach_date").cast("date"))
    .groupBy("month")
    .agg(
        F.countDistinct("neo_id").alias("asteroids_count"),
        F.count("*").alias("approaches_count"),
        F.countDistinct(F.when(F.col("is_hazardous"), F.col("neo_id"))).alias("hazardous_count"),
        F.max("velocity_km_s").alias("max_velocity_km_s"),
        F.min("miss_distance_lunar").alias("closest_miss_lunar"),
        F.max("diameter_max_m").alias("largest_diameter_m"),
        F.countDistinct("approach_date").alias("days_with_data"),
    )
    .withColumn("days_in_month", F.dayofmonth(F.last_day("month")))
    .withColumn("month_complete", F.col("days_with_data") == F.col("days_in_month"))
    .withColumn("hazardous_pct", F.round(100 * F.col("hazardous_count") / F.col("asteroids_count"), 2))
)

w = Window.orderBy("month")
monthly = (
    by_month
    .withColumn("prev_month", F.lag("month").over(w))
    .withColumn("prev_month_complete", F.lag("month_complete").over(w))
    .withColumn("prev_month_count", F.lag("asteroids_count").over(w))
    .withColumn(
        "mom_change_pct",
        F.when(
            F.col("month_complete")
            & F.col("prev_month_complete")
            & (F.col("prev_month") == F.add_months("month", -1)),
            F.round(100 * (F.col("asteroids_count") - F.col("prev_month_count")) / F.col("prev_month_count"), 2),
        ),
    )
    .drop("prev_month", "prev_month_complete")
)
save(monthly, GOLD_MONTHLY_TABLE,
     "Asteroides por mês (UTC). asteroids_count = asteroides distintos; approaches_count = aproximações. "
     "Meses com month_complete = false têm dias faltando e não devem ser comparados; mom_change_pct só existe "
     "entre dois meses completos e consecutivos. Origem: neows.silver.neo_approaches, orbiting_body = Earth e qualidade_ok")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · As passagens mais próximas

# COMMAND ----------

closest = (
    silver
    .withColumn("rank_closest", F.dense_rank().over(Window.orderBy("miss_distance_km")))
    .filter(F.col("rank_closest") <= TOP_N)
    .select("rank_closest", "neo_name", "approach_date", "miss_distance_km", "miss_distance_lunar",
            "velocity_km_s", "diameter_avg_m", "is_hazardous", "jpl_url")
    .orderBy("rank_closest")
)
save(closest, GOLD_CLOSEST_TABLE,
     f"Top {TOP_N} posições de passagens mais próximas da Terra no período carregado. Usa dense_rank: distâncias "
     f"empatadas dividem a posição, então pode haver mais de {TOP_N} linhas. Origem: neows.silver.neo_approaches, "
     "orbiting_body = Earth e qualidade_ok")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência
# MAGIC As Gold diária e mensal repartem as mesmas aproximações de jeitos diferentes: a soma de cada uma tem que bater
# MAGIC com a Silver filtrada. Diferença = alguma Gold perdeu ou duplicou linhas, e o job falha.

# COMMAND ----------

check = {
    "silver": silver.count(),
    "daily": spark.table(GOLD_DAILY_TABLE).agg(F.sum("asteroids_count")).first()[0] or 0,
    "monthly": spark.table(GOLD_MONTHLY_TABLE).agg(F.sum("approaches_count")).first()[0] or 0,
}
print(check)
if len(set(check.values())) != 1:
    raise ValueError(f"Gold não bate com a Silver: {check}")

# COMMAND ----------

display(spark.table(GOLD_MONTHLY_TABLE).orderBy("month"))
