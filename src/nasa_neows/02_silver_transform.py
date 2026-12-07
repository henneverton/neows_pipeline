# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver_transform · da Bronze para a Silver, uma linha por aproximação
# MAGIC
# MAGIC **neows_pipeline · NASA NeoWs (asteroides próximos da Terra) · camada Silver**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | nenhum |
# MAGIC | **Entra** | `neows.bronze.neo_feed_raw` · 1 linha = 1 janela de até 8 dias da API |
# MAGIC | **Sai** | `neows.silver.neo_approaches` · 1 linha = 1 aproximação (asteroide x data x corpo orbitado), na versão mais recente |
# MAGIC | **Chave** | `(neo_id, approach_date, orbiting_body)` |
# MAGIC | **Regra** | rodar de novo sem a NASA ter mudado nada mexe em **zero linhas** |
# MAGIC
# MAGIC As quatro regras da Silver:
# MAGIC 1. **Grão.** `near_earth_objects` é um mapa data -> lista de asteroides, e cada asteroide tem uma lista de
# MAGIC    `close_approach_data`: dois níveis de `explode`, uma linha por aproximação.
# MAGIC 2. **Tipo.** Contrato explícito (`CREATE TABLE` com `COMMENT`): velocidade e distância chegam como texto e viram `DOUBLE`.
# MAGIC 3. **Escopo.** Só sai linha sem chave (sem ela não há `MERGE`). Valor implausível **fica**, marcado em
# MAGIC    `qualidade_ok = false`: quem filtra é a Gold.
# MAGIC 4. **Versão.** A NASA refina órbitas, mas o `/feed` não tem campo de "última revisão". Então a versão é decidida
# MAGIC    pelo conteúdo: `row_hash` das colunas de negócio. O `MERGE` só atualiza quando o hash muda, e o
# MAGIC    Change Data Feed guarda o antes e o depois de cada revisão real.

# COMMAND ----------

BRONZE_TABLE = "neows.bronze.neo_feed_raw"
SILVER_TABLE = "neows.silver.neo_approaches"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Contrato da Silver
# MAGIC - `PRIMARY KEY` no Unity Catalog é **informativa**: documenta a chave, mas quem impede duplicata é o `MERGE`.
# MAGIC - `delta.enableChangeDataFeed` ligado desde a criação: permite medir quanto as estimativas da NASA mudam
# MAGIC   (`table_changes`).
# MAGIC - Migração: a versão antiga da tabela foi criada por inferência, sem `row_hash` nem CDF. Ela é derivada da Bronze
# MAGIC   inteira, então é recriada uma vez e reconstruída na mesma execução. Mudanças futuras de contrato devem ser
# MAGIC   `ALTER TABLE`, para não perder o histórico do CDF.

# COMMAND ----------

if spark.catalog.tableExists(SILVER_TABLE) and "row_hash" not in spark.table(SILVER_TABLE).columns:
    print(f"{SILVER_TABLE} está no formato antigo (sem row_hash/CDF): recriando a partir da Bronze")
    spark.sql(f"DROP TABLE {SILVER_TABLE}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
  neo_id               STRING    NOT NULL COMMENT 'Identificador do asteroide na NASA (SPK-ID)',
  approach_date        DATE      NOT NULL COMMENT 'Data da aproximação (close_approach_date)',
  orbiting_body        STRING    NOT NULL COMMENT 'Corpo do qual o asteroide se aproxima. A Gold usa só Earth',
  neo_name             STRING    COMMENT 'Designação, ex.: (2010 PK9)',
  jpl_url              STRING    COMMENT 'Página do objeto no JPL',
  absolute_magnitude_h DOUBLE    COMMENT 'Brilho intrínseco: quanto menor, maior o objeto',
  is_hazardous         BOOLEAN   COMMENT 'Potencialmente perigoso segundo a NASA. Pode mudar quando a órbita é refinada',
  is_sentry_object     BOOLEAN   COMMENT 'Monitorado pelo sistema Sentry de risco de impacto',
  diameter_min_m       DOUBLE    COMMENT 'Diâmetro mínimo estimado, em metros (calculado a partir da magnitude)',
  diameter_max_m       DOUBLE    COMMENT 'Diâmetro máximo estimado, em metros',
  diameter_avg_m       DOUBLE    COMMENT 'Média de diameter_min_m e diameter_max_m',
  approach_ts          TIMESTAMP COMMENT 'Instante da maior aproximação, em UTC (epoch_date_close_approach)',
  velocity_km_s        DOUBLE    COMMENT 'Velocidade relativa, em km/s',
  velocity_km_h        DOUBLE    COMMENT 'Velocidade relativa, em km/h',
  miss_distance_km     DOUBLE    COMMENT 'Distância mínima de passagem, em km. É estimativa: muda com o refinamento da órbita',
  miss_distance_lunar  DOUBLE    COMMENT 'Distância mínima de passagem, em distâncias lunares (a NeoWs usa 1 = 384.570 km)',
  miss_distance_au     DOUBLE    COMMENT 'Distância mínima de passagem, em unidades astronômicas',
  qualidade_ok         BOOLEAN   NOT NULL COMMENT 'false se velocidade <= 0, distância < 0 ou diâmetro máximo < mínimo. A linha fica; a Gold filtra',
  row_hash             STRING    NOT NULL COMMENT 'SHA-256 das colunas de negócio. O MERGE só atualiza quando ele muda',
  ingestion_ts         TIMESTAMP COMMENT 'Quando a API devolveu a versão atual (gravação do arquivo na landing). Decide qual ingestão é a mais nova',
  silver_processed_ts  TIMESTAMP COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT neo_approaches_pk PRIMARY KEY (neo_id, approach_date, orbiting_body)
)
COMMENT 'Uma aproximação de asteroide por linha (asteroide x data x corpo orbitado), na versão mais recente da NASA NeoWs. Inclui linhas com qualidade_ok = false'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

COLUNAS = spark.table(SILVER_TABLE).columns   # o contrato, lido da própria tabela

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O schema do JSON
# MAGIC A Bronze guarda a resposta como texto (`raw_json`). Para ler, o `from_json` recebe um schema **explícito**, e não
# MAGIC inferido: campo que a NASA renomear vira nulo em vez de mudar o schema sem ninguém ver.
# MAGIC
# MAGIC | Campo | Formato na API | Detalhe |
# MAGIC |---|---|---|
# MAGIC | `near_earth_objects` | **mapa** data -> lista de asteroides | `MapType`, não lista: as chaves são datas |
# MAGIC | `close_approach_data` | lista por asteroide | segundo nível de `explode` |
# MAGIC | `relative_velocity`, `miss_distance` | números **como texto** | lidos como `StringType`, convertidos para `DOUBLE` no passo 2 |
# MAGIC | `epoch_date_close_approach` | ms desde 1970 | vira `approach_ts` em UTC |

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

# MAGIC %md
# MAGIC ## 2 · Grão e tipo
# MAGIC Três `explode`: o mapa de datas vira linhas, a lista de asteroides de cada data vira linhas, e a lista de
# MAGIC aproximações de cada asteroide vira linhas. No fim, uma linha por aproximação, com nomes e tipos do contrato.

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Escopo e regras de qualidade
# MAGIC Cada regra saiu de olhar o dado, e cada uma decide o que acontece com a linha que a viola:
# MAGIC
# MAGIC | Regra | Por quê | O que acontece |
# MAGIC |---|---|---|
# MAGIC | chave sem nulo (`neo_id`, `approach_date`, `orbiting_body`) | sem chave a linha não casa no `MERGE` e seria reinserida a cada execução | **sai da Silver** |
# MAGIC | velocidade relativa > 0 | asteroide parado em relação à Terra não é aproximação | fica, com `qualidade_ok = false` |
# MAGIC | distância de passagem >= 0 | distância negativa não existe | fica, com `qualidade_ok = false` |
# MAGIC | diâmetro máximo >= mínimo | a faixa estimada não pode estar invertida | fica, com `qualidade_ok = false` |
# MAGIC | uma linha por chave, e Silver = Bronze | duplicata ou perda contaminaria a Gold | **o job falha** (seção 6) |
# MAGIC
# MAGIC Escopo: a Silver guarda **todos** os corpos orbitados que a API mandar e as linhas implausíveis, marcadas.
# MAGIC Quem filtra (`orbiting_body = 'Earth'` e `qualidade_ok`) é a Gold, onde a pergunta é conhecida. Valor nulo não
# MAGIC reprova: falta de dado não é dado errado.
# MAGIC
# MAGIC Uma regra que parece óbvia e **não** vale aqui: "data não pode estar no futuro". Na NeoWs, aproximação futura é
# MAGIC previsão, e é dado bom: o `/feed` aceita datas futuras e a Bronze rebusca até hoje.

# COMMAND ----------

key_ok = F.col("neo_id").isNotNull() & F.col("approach_date").isNotNull() & F.col("orbiting_body").isNotNull()
with_key = parsed.filter(key_ok)
sem_chave = parsed.filter(~key_ok).count()

REGRAS = {
    "velocidade relativa > 0": F.col("velocity_km_s") > 0,
    "distância de passagem >= 0": F.col("miss_distance_km") >= 0,
    "diâmetro máximo >= mínimo": F.col("diameter_max_m") >= F.col("diameter_min_m"),
}
quality = F.lit(True)
for regra in REGRAS.values():
    quality = quality & F.coalesce(regra, F.lit(True))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Versão: uma linha por chave, com hash do conteúdo
# MAGIC A mesma aproximação vem em várias ingestões (o job rebusca 30 dias). Fica a da ingestão mais recente.
# MAGIC O `row_hash` cobre só colunas de negócio: datas de ingestão e de processamento não entram, senão toda linha
# MAGIC pareceria "mudada" a cada execução.

# COMMAND ----------

BUSINESS_COLS = [
    "neo_name", "jpl_url", "absolute_magnitude_h", "is_hazardous", "is_sentry_object",
    "diameter_min_m", "diameter_max_m", "approach_ts", "velocity_km_s", "velocity_km_h",
    "miss_distance_km", "miss_distance_lunar", "miss_distance_au",
]

latest = Window.partitionBy("neo_id", "approach_date", "orbiting_body").orderBy(F.desc("ingestion_ts"))
updates = (
    with_key
    .withColumn("rn", F.row_number().over(latest)).filter("rn = 1").drop("rn")
    .withColumn("diameter_avg_m", F.round((F.col("diameter_min_m") + F.col("diameter_max_m")) / 2, 2))
    .withColumn("qualidade_ok", quality)
    .withColumn("row_hash", F.sha2(F.to_json(F.struct(*BUSINESS_COLS)), 256))
    .withColumn("silver_processed_ts", F.current_timestamp())
    .select(*COLUNAS)                      # mesma ordem e mesmos nomes da tabela, ou erro aqui
)

# COMMAND ----------

# MAGIC %md
# MAGIC Quantas linhas cada regra pega, antes do `MERGE`. Chave nula é contada na Bronze explodida (todas as
# MAGIC ingestões); as demais, na versão mais recente de cada aproximação, que é o que entra na Silver.

# COMMAND ----------

violacoes = updates.agg(*[F.count_if(~F.coalesce(c, F.lit(True))).alias(r) for r, c in REGRAS.items()]).first()
dq = [("chave sem nulo", sem_chave, "sai da Silver")] + [
    (r, violacoes[r], "fica, qualidade_ok = false") for r in REGRAS
]
display(spark.createDataFrame(dq, "regra STRING, linhas_que_violam LONG, o_que_acontece STRING"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · MERGE
# MAGIC Três casos, uma instrução:
# MAGIC
# MAGIC | A origem traz | A Silver tem | Resultado |
# MAGIC |---|---|---|
# MAGIC | chave nova | nada | `WHEN NOT MATCHED` → **INSERT** |
# MAGIC | chave existente, conteúdo diferente, ingestão mais nova | versão anterior | `WHEN MATCHED AND ...` → **UPDATE** (o CDF guarda antes e depois) |
# MAGIC | chave existente, mesmo conteúdo | a mesma versão | casa, mas a condição é falsa → **nada** |
# MAGIC
# MAGIC Sem a condição no `WHEN MATCHED`, toda execução reescreveria a Silver inteira, mesmo sem a NASA ter mudado nada,
# MAGIC e o CDF registraria todas as linhas como alteradas. Esperado na 2ª execução seguida: `num_affected_rows = 0`.

# COMMAND ----------

updates.createOrReplaceTempView("silver_updates")
result = spark.sql(f"""
    MERGE INTO {SILVER_TABLE} t
    USING silver_updates s
      ON t.neo_id = s.neo_id AND t.approach_date = s.approach_date AND t.orbiting_body = s.orbiting_body
    WHEN MATCHED AND s.row_hash <> t.row_hash AND s.ingestion_ts > t.ingestion_ts THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferência
# MAGIC A Silver tem que ter **exatamente** uma linha para cada chave distinta que existe na Bronze, e nenhuma chave
# MAGIC repetida. Se perder ou duplicar linhas, a Gold herda o erro, e a conferência da Gold não percebe: ela compara
# MAGIC com a Silver. Diferença aqui falha o job.
# MAGIC
# MAGIC Depois, quantas linhas da Silver inteira estão com `qualidade_ok = false`. Um número alto vale investigar antes
# MAGIC de olhar a Gold: ou a NASA mudou algo, ou a regra está errada.

# COMMAND ----------

silver = spark.table(SILVER_TABLE)
check = {
    "bronze_chaves": updates.count(),   # uma linha por chave distinta da Bronze inteira
    "silver_linhas": silver.count(),
    "silver_chaves": silver.select("neo_id", "approach_date", "orbiting_body").distinct().count(),
}
print(check)
if len(set(check.values())) != 1:
    raise ValueError(f"Silver não bate com a Bronze: {check}")

# COMMAND ----------

display(
    spark.table(SILVER_TABLE)
    .groupBy("qualidade_ok").count()
)

# COMMAND ----------

display(spark.table(SILVER_TABLE).orderBy(F.desc("approach_date")).limit(20))
