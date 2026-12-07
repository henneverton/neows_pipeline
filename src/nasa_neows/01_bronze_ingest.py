# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingest · asteroides, da API NeoWs até a Bronze
# MAGIC
# MAGIC **neows_pipeline · NASA NeoWs (asteroides próximos da Terra) · camada Bronze**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `start_date` e `end_date` (vazios = últimos 30 dias) · `extrair` (`sim` ou `nao`) |
# MAGIC | **Entra** | API NASA NeoWs `/feed`, em janelas de até 8 dias · secret `nasa/api_key` |
# MAGIC | **Sai** | `landing/feed/ingestao=AAAA-MM-DD/<início>_<fim>.json` e `neows.bronze.neo_feed_raw` |
# MAGIC | **Memória** | `checkpoints/feed`: o que o Auto Loader já carregou |
# MAGIC | **Regra** | só vai para a landing o que foi conferido; rodar de novo no mesmo dia não chama a API nem grava nada |
# MAGIC
# MAGIC Duas etapas, como no projeto sismos: **extração** (API → arquivo na landing, conferido) e **carga**
# MAGIC (landing → tabela, com Auto Loader). A Bronze guarda o JSON **sem transformar**: renomear, tipar e deduplicar
# MAGIC é trabalho da Silver.
# MAGIC
# MAGIC **Por que rebuscar 30 dias todo dia?** A NASA refina órbitas: a distância, o diâmetro e até o
# MAGIC `is_potentially_hazardous_asteroid` de uma aproximação mudam com o tempo. Cada dia de ingestão vira uma pasta
# MAGIC da landing com o que a API dizia naquele dia, e a Bronze vira o histórico dessas revisões. A repetição é
# MAGIC proposital, e quem deduplica é a Silver.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Estrutura e configuração
# MAGIC - **Onde grava:** fixo. O catálogo `neows` (criado uma vez, ver README) tem um schema por camada; os volumes
# MAGIC   `landing` e `checkpoints` ficam na Bronze e são garantidos aqui, com `IF NOT EXISTS`.
# MAGIC - **Landing e checkpoint saem do mesmo tópico** (`feed`): um checkpoint por tabela, nunca compartilhado.
# MAGIC - **A chave:** própria (grátis em api.nasa.gov, 2.000 req/hora), no secret scope `nasa`. Nunca no código, nunca
# MAGIC   num arquivo, nunca numa tabela. Sem o secret, o notebook para **aqui**, e não lá na frente com um `403` confuso.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS neows.bronze;
# MAGIC CREATE VOLUME IF NOT EXISTS neows.bronze.landing;
# MAGIC CREATE VOLUME IF NOT EXISTS neows.bronze.checkpoints;

# COMMAND ----------

TOPICO = "feed"
BRONZE_TABLE = "neows.bronze.neo_feed_raw"
LANDING = f"/Volumes/neows/bronze/landing/{TOPICO}"
CKPT = f"/Volumes/neows/bronze/checkpoints/{TOPICO}"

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
# MAGIC ## 1 · Parâmetros
# MAGIC - `start_date` e `end_date` são a **fatia** da API. Vazios (o padrão do Job), valem os últimos 30 dias até hoje.
# MAGIC   Para uma carga histórica, informe o período: a janela de 8 dias é montada sozinha.
# MAGIC - `extrair = nao` pula a API e só carrega o que já está na landing (útil para reprocessar sem gastar cota).
# MAGIC
# MAGIC Os valores chegam como texto, do widget ou do parâmetro do Job, e são convertidos aqui.

# COMMAND ----------

import os
import re
import time
import requests
from datetime import date, timedelta
from pyspark.sql import functions as F

dbutils.widgets.text("start_date", "")
dbutils.widgets.text("end_date", "")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

HOJE = date.today()   # UTC no serverless
end = date.fromisoformat(dbutils.widgets.get("end_date").strip() or str(HOJE))
start = date.fromisoformat(dbutils.widgets.get("start_date").strip() or str(end - timedelta(days=30)))
EXTRAIR = dbutils.widgets.get("extrair") == "sim"
if start > end:
    raise ValueError(f"start_date {start} é depois de end_date {end}")

DESTINO = f"{LANDING}/ingestao={HOJE}"
print(f"período={start}..{end}  extrair={EXTRAIR}\n  -> {DESTINO}/\n  -> {BRONZE_TABLE}\n  ckpt {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · O contrato da API
# MAGIC
# MAGIC | | NeoWs `/feed` | Tratamento |
# MAGIC |---|---|---|
# MAGIC | janela | no máximo **8 dias inclusivos** (9 dias devolve `400`) | o período é quebrado em janelas de `MAX_WINDOW_DAYS` |
# MAGIC | cota | 2.000 req/hora, saldo em `X-Ratelimit-Remaining` | pausa de 1h quando o saldo chega a 5 |
# MAGIC | `429` e `5xx` | temporários | nova tentativa, até 5, respeitando `Retry-After` |
# MAGIC | `400` e `403` | pedido errado ou chave inválida | falha direto: repetir não resolve |
# MAGIC | `links.self/next/previous` | trazem a `api_key` em texto | mascarada (`api_key=***`) antes de gravar |
# MAGIC | `element_count` | total de asteroides na resposta | conferido contra o que veio de fato |
# MAGIC
# MAGIC `2026-11-01..2026-11-30` vira `01..08`, `09..16`, `17..24` e `25..30`. A última janela é mais curta, nunca maior.

# COMMAND ----------

def windows(start: date, end: date, size: int):
    cur = start
    while cur <= end:
        yield cur, min(cur + timedelta(days=size - 1), end)
        cur += timedelta(days=size)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Extração: API → landing
# MAGIC Uma função por responsabilidade:
# MAGIC - `mask_key`: tira a chave do texto antes de ele ir para qualquer lugar (arquivo ou mensagem de erro).
# MAGIC - `check_complete`: o equivalente ao "`/count` tem que bater" do sismos. O `element_count` bate com o total de
# MAGIC   asteroides listados? Todas as datas da janela estão no mapa `near_earth_objects`? Qualquer "não" é erro.
# MAGIC - `fetch_window`: chama a API com retry só para erros temporários e cuida da cota.
# MAGIC - `extract_window`: busca, confere e grava **um** arquivo.
# MAGIC
# MAGIC Regras da landing, as mesmas do sismos:
# MAGIC - **Só grava o que foi conferido.** Resposta incompleta não vira arquivo.
# MAGIC - **Como veio.** O arquivo é o texto da resposta, sem reprocessar o JSON. A única diferença é a chave mascarada:
# MAGIC   a NeoWs devolve a `api_key` dentro do corpo, e ela não pode parar num arquivo.
# MAGIC - **Caminho determinístico:** `ingestao=<dia>/<início>_<fim>.json` depende só do dia e da janela. Arquivo que já
# MAGIC   existe é pulado: rodar de novo no mesmo dia não chama a API nem cria nada para o Auto Loader carregar.
# MAGIC - **Uma janela que falha não interrompe as outras**, mas o notebook termina vermelho, antes da carga. A próxima
# MAGIC   execução só busca o que falta.

# COMMAND ----------

RETRY_STATUS = {429, 500, 502, 503, 504}   # 400/403 são erros de requisição/chave: falha direto
MIN_REMAINING = 5                          # pausa antes de esgotar a cota horária

def mask_key(text: str) -> str:
    return re.sub(r"api_key=[^&\"\s]+", "api_key=***", text)

def check_complete(body: dict, w_start: date, w_end: date) -> int:
    neos = body.get("near_earth_objects") or {}
    received = sum(len(v) for v in neos.values())
    if received != body.get("element_count"):
        raise ValueError(f"element_count={body.get('element_count')}, vieram {received}")
    expected = {(w_start + timedelta(days=d)).isoformat() for d in range((w_end - w_start).days + 1)}
    missing = sorted(expected - set(neos))
    if missing:
        raise ValueError(f"datas ausentes na resposta: {missing}")
    return received

def fetch_window(w_start: date, w_end: date) -> requests.Response:
    params = {"start_date": w_start.isoformat(), "end_date": w_end.isoformat(), "api_key": API_KEY}
    for attempt in range(5):
        try:
            resp = requests.get(FEED_URL, params=params, timeout=60)
        except requests.RequestException:
            time.sleep(2 ** attempt * 5)
            continue
        if resp.status_code in RETRY_STATUS:
            retry_after = resp.headers.get("Retry-After", "")
            time.sleep(int(retry_after) if retry_after.isdigit() else 2 ** attempt * 15)
            continue
        if not resp.ok:
            raise RuntimeError(f"NeoWs HTTP {resp.status_code}: {mask_key(resp.text)[:300]}")
        break
    else:
        raise RuntimeError("NeoWs falhou após 5 tentativas")

    remaining = int(resp.headers.get("X-Ratelimit-Remaining", MIN_REMAINING + 1))
    if remaining <= MIN_REMAINING:
        print(f"Cota quase esgotada ({remaining}); aguardando 1h")
        time.sleep(3600)
    return resp

def extract_window(w_start: date, w_end: date) -> str:
    path = f"{DESTINO}/{w_start}_{w_end}.json"
    if os.path.exists(path):
        return "já extraída hoje"
    resp = fetch_window(w_start, w_end)
    n = check_complete(resp.json(), w_start, w_end)
    os.makedirs(DESTINO, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(mask_key(resp.text))
    return f"{n:>4} asteroides"

def extract(start: date, end: date) -> None:
    falhas = []
    for a, b in windows(start, end, MAX_WINDOW_DAYS):
        try:
            print(f"✓ {a}..{b}  {extract_window(a, b)}")
        except Exception as erro:
            falhas.append((f"{a}..{b}", mask_key(str(erro))))
            print(f"✗ {a}..{b}  {mask_key(str(erro))}")
        time.sleep(1)
    if falhas:
        raise Exception(f"{len(falhas)} janela(s) falharam, nada foi carregado: {falhas}")

# COMMAND ----------

if EXTRAIR:
    extract(start, end)
else:
    print("extrair=nao: carregando só o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Carga: landing → Bronze (Auto Loader)
# MAGIC O Auto Loader lê só os arquivos que o checkpoint ainda não viu, e grava a tabela e o checkpoint na mesma
# MAGIC transação. Rodar de novo sem arquivo novo: **0 linhas novas**, e nenhuma versão nova na tabela.
# MAGIC
# MAGIC **Por que `text` com `wholeText`, e não `json`?** No sismos, o JSON tem forma fixa (`features` é uma lista). Na
# MAGIC NeoWs, `near_earth_objects` é um mapa cujas **chaves são datas**: com `json` e `inferColumnTypes`, cada dia novo
# MAGIC viraria uma coluna nova, e o schema mudaria todo dia. Lido como texto, cada arquivo vira **uma** linha com o
# MAGIC JSON inteiro em `raw_json`, e o schema explícito fica na Silver.
# MAGIC
# MAGIC Colunas de origem, como no sismos: `_source_file` (o arquivo), `ingestao` (a pasta, por partição),
# MAGIC `start_date`/`end_date` (a janela, do nome do arquivo) e `ingestion_ts`. O `ingestion_ts` é a hora em que o
# MAGIC arquivo foi gravado, ou seja, **quando a API disse aquilo**, e não a hora da carga: é ele que a Silver usa para
# MAGIC escolher a versão mais nova, mesmo que dois dias de landing sejam carregados juntos.
# MAGIC
# MAGIC Recomeçar do zero: apague a tabela **e** o checkpoint, juntos (célula no fim). Um sem o outro duplica ou perde dado.

# COMMAND ----------

def load_bronze(landing: str, table: str, ckpt: str) -> int:
    antes = spark.table(table).count() if spark.catalog.tableExists(table) else 0
    janela = r"(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\.json$"
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "text")
            .option("wholeText", "true")
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.partitionColumns", "ingestao")
            .load(landing + "/")
            .select(
                F.regexp_extract("_metadata.file_path", janela, 1).alias("start_date"),
                F.regexp_extract("_metadata.file_path", janela, 2).alias("end_date"),
                F.col("value").alias("raw_json"),
                F.col("ingestao"),
                F.col("_metadata.file_modification_time").alias("ingestion_ts"),
                F.current_timestamp().alias("_ingested_at"),
                F.col("_metadata.file_path").alias("_source_file"),
            )
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .toTable(table)
    ).awaitTermination()

    depois = spark.table(table).count()
    print(table)
    print(f"  nesta execução:  {depois - antes} linhas (janelas)")
    print(f"  total na tabela: {depois} linhas")
    return depois - antes

load_bronze(LANDING, BRONZE_TABLE, CKPT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Conferência: landing x Bronze
# MAGIC Cada arquivo da landing tem que estar na Bronze **uma vez**: nem faltando, nem repetido.

# COMMAND ----------

arquivos = {
    f"{LANDING}/{d.name}{a.name}"
    for d in dbutils.fs.ls(LANDING) if d.name.startswith("ingestao=")
    for a in dbutils.fs.ls(f"{LANDING}/{d.name}") if a.name.endswith(".json")
}
bronze = spark.table(BRONZE_TABLE)
na_bronze = {r[0].replace("dbfs:", "") for r in bronze.select("_source_file").collect()}
check = {
    "arquivos_landing": len(arquivos),
    "linhas_bronze": bronze.count(),
    "arquivos_distintos_bronze": len(na_bronze),
}
print(check)
if len(set(check.values())) != 1 or arquivos != na_bronze:
    raise ValueError(f"Landing não bate com a Bronze: {check}")

display(bronze.orderBy(F.desc("ingestion_ts"), "start_date").drop("raw_json").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC Tabela e checkpoint andam juntos. A landing fica: a carga seguinte relê todos os arquivos.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {BRONZE_TABLE}"); dbutils.fs.rm(CKPT, True)
