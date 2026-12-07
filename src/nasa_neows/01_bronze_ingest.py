# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingest · asteroides, da API NeoWs até a Bronze
# MAGIC
# MAGIC **neows_pipeline · NASA NeoWs (asteroides próximos da Terra) · camada Bronze**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `start_date` (padrão: hoje − 30 dias) · `end_date` (padrão: hoje) |
# MAGIC | **Entra** | API NASA NeoWs `/feed`, em janelas de até 8 dias · secret `nasa/api_key` |
# MAGIC | **Sai** | `neows.bronze.neo_feed_raw` · 1 linha = 1 resposta da API (uma janela), guardada como veio |
# MAGIC | **Modo** | append-only: nenhuma execução apaga ou altera o que já está na Bronze |
# MAGIC | **Regra** | resposta incompleta **falha o job**: nada entra na Bronze sem passar pela conferência |
# MAGIC
# MAGIC A Bronze guarda o JSON **sem transformar**. A única alteração é mascarar a `api_key`, que a API devolve dentro
# MAGIC da própria resposta. Renomear campos, tipar e deduplicar é trabalho da Silver.
# MAGIC
# MAGIC **Por que rebuscar 30 dias todo dia?** A NASA refina órbitas: a distância, o diâmetro e até o
# MAGIC `is_potentially_hazardous_asteroid` de uma aproximação mudam com o tempo. Cada ingestão guarda o que a API dizia
# MAGIC naquele momento, e a Bronze vira o histórico dessas revisões. A repetição é proposital, e quem deduplica é a Silver.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Configuração
# MAGIC - **Onde grava:** fixo, `neows.bronze.neo_feed_raw`. O catálogo `neows` é do pipeline, com um schema por
# MAGIC   camada (`bronze`, `silver`, `gold`). Não é parâmetro: não há como gravar em outro lugar por engano.
# MAGIC   O catálogo e os schemas são criados uma vez, fora do notebook (ver README).
# MAGIC - **A chave:** própria (grátis em api.nasa.gov, 2.000 req/hora), no secret scope `nasa`. Nunca no código, nunca
# MAGIC   numa tabela. Sem o secret, o notebook para **aqui**, com a instrução de como criar, e não lá na frente com um
# MAGIC   `403` confuso.

# COMMAND ----------

BRONZE_TABLE = "neows.bronze.neo_feed_raw"

FEED_URL = "https://api.nasa.gov/neo/rest/v1/feed"
MAX_WINDOW_DAYS = 8   # a API aceita end_date - start_date <= 7, ou seja, 8 dias inclusivos

try:
    API_KEY = dbutils.secrets.get(scope="nasa", key="api_key")
except Exception as e:
    raise RuntimeError(
        "Secret nasa/api_key não encontrado. Crie com: "
        "databricks secrets put-secret nasa api_key"
    ) from e

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato da API
# MAGIC O que a NeoWs exige, e o que este notebook faz com cada coisa:
# MAGIC
# MAGIC | | NeoWs `/feed` | Tratamento |
# MAGIC |---|---|---|
# MAGIC | janela | no máximo **8 dias inclusivos** (9 dias devolve `400`) | o período é quebrado em janelas de `MAX_WINDOW_DAYS` |
# MAGIC | cota | 2.000 req/hora, saldo em `X-Ratelimit-Remaining` | pausa de 1h quando o saldo chega a 5 |
# MAGIC | `429` e `5xx` | temporários | nova tentativa, até 5, respeitando `Retry-After` |
# MAGIC | `400` e `403` | pedido errado ou chave inválida | falha direto: repetir não resolve |
# MAGIC | `links.self/next/previous` | trazem a `api_key` em texto | mascarada (`api_key=***`) antes de gravar |
# MAGIC | `element_count` | total de asteroides na resposta | conferido contra o que veio de fato |

# COMMAND ----------

import re
import time
import requests
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("start_date", str(date.today() - timedelta(days=30)))
dbutils.widgets.text("end_date", str(date.today()))
start = date.fromisoformat(dbutils.widgets.get("start_date"))
end = date.fromisoformat(dbutils.widgets.get("end_date"))

print(f"período={start}..{end}  ->  {BRONZE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Janelas de 8 dias
# MAGIC `2026-11-01..2026-11-30` vira `01..08`, `09..16`, `17..24` e `25..30`. A última janela é mais curta, nunca maior.

# COMMAND ----------

def windows(start: date, end: date, size: int):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=size - 1), end)
        cur += timedelta(days=size)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Chamada, máscara e conferência
# MAGIC Três funções, uma responsabilidade cada:
# MAGIC - `mask_key`: tira a chave do texto antes de ele ir para qualquer lugar (tabela ou mensagem de erro).
# MAGIC - `check_complete`: o equivalente ao "`/count` tem que bater com o que veio" do projeto sismos. Duas perguntas:
# MAGIC   o `element_count` bate com o total de asteroides listados? Todas as datas da janela estão no mapa
# MAGIC   `near_earth_objects`? Qualquer "não" levanta erro.
# MAGIC - `fetch_window`: chama a API com retry só para erros temporários, cuida da cota e devolve uma linha da Bronze.

# COMMAND ----------

RETRY_STATUS = {429, 500, 502, 503, 504}   # 400/403 são erros de requisição/chave: falha direto
MIN_REMAINING = 5                          # pausa antes de esgotar a cota horária

def mask_key(text: str) -> str:
    return re.sub(r"api_key=[^&\"\s]+", "api_key=***", text)

def check_complete(body: dict, w_start: date, w_end: date) -> None:
    neos = body.get("near_earth_objects") or {}
    received = sum(len(v) for v in neos.values())
    if received != body.get("element_count"):
        raise ValueError(f"{w_start}..{w_end}: element_count={body.get('element_count')}, vieram {received}")
    expected = {(w_start + timedelta(days=d)).isoformat() for d in range((w_end - w_start).days + 1)}
    missing = sorted(expected - set(neos))
    if missing:
        raise ValueError(f"{w_start}..{w_end}: datas ausentes na resposta: {missing}")

def fetch_window(w_start: date, w_end: date) -> dict:
    params = {"start_date": w_start.isoformat(), "end_date": w_end.isoformat(), "api_key": API_KEY}
    for attempt in range(5):
        try:
            resp = requests.get(FEED_URL, params=params, timeout=60)
        except requests.RequestException:
            time.sleep(2 ** attempt * 5)
            continue
        if resp.status_code in RETRY_STATUS:
            time.sleep(int(resp.headers.get("Retry-After", 2 ** attempt * 15)))
            continue
        if not resp.ok:
            raise RuntimeError(f"NeoWs HTTP {resp.status_code} em {w_start}..{w_end}: {mask_key(resp.text)[:300]}")
        break
    else:
        raise RuntimeError(f"NeoWs falhou após retries em {w_start}..{w_end}")

    remaining = int(resp.headers.get("X-Ratelimit-Remaining", MIN_REMAINING + 1))
    if remaining <= MIN_REMAINING:
        print(f"Cota quase esgotada ({remaining}); aguardando 1h")
        time.sleep(3600)

    check_complete(resp.json(), w_start, w_end)

    return {
        "start_date": w_start.isoformat(),
        "end_date": w_end.isoformat(),
        "source_url": f"{FEED_URL}?start_date={w_start}&end_date={w_end}",
        "raw_json": mask_key(resp.text),
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Extração
# MAGIC Todas as janelas são buscadas e conferidas **antes** de gravar. Se uma falhar, nada é gravado: a próxima
# MAGIC execução rebusca o período inteiro, então não há lacuna a remendar.
# MAGIC
# MAGIC Cada linha leva sua origem: `start_date`, `end_date` e `source_url` (já sem a chave), mais `ingestion_ts`
# MAGIC (quando entrou) e `batch_id` (qual execução). É o `ingestion_ts` que a Silver usa para escolher a versão mais nova.

# COMMAND ----------

rows = [fetch_window(a, b) for a, b in windows(start, end, MAX_WINDOW_DAYS)]

schema = StructType([StructField(n, StringType()) for n in ("start_date", "end_date", "source_url", "raw_json")])

df = (
    spark.createDataFrame(rows, schema)
    .withColumn("ingestion_ts", F.current_timestamp())
    .withColumn("batch_id", F.lit(f"{start}_{end}"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Gravação na Bronze
# MAGIC `append`, sempre. Um `overwrite` aqui jogaria fora o histórico de revisões, que não dá para buscar de novo:
# MAGIC a API só responde o que diz **hoje**.

# COMMAND ----------

df.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)
print(f"{df.count()} janelas gravadas em {BRONZE_TABLE}")

# COMMAND ----------

display(spark.table(BRONZE_TABLE).orderBy(F.desc("ingestion_ts")).limit(10))
