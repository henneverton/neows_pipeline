# neows_pipeline

Pipeline em arquitetura medalhão (Bronze → Silver → Gold) no Databricks, empacotado como **Databricks Asset Bundle**, com os asteroides que passam perto da Terra segundo a API **NASA NeoWs**.

A pergunta que a Gold responde: **quantos asteroides passam perto da Terra, quantos são perigosos, quão rápido e quão perto.**

| Job | Fonte | Catálogo | Notebooks |
|---|---|---|---|
| `nasa_neows_pipeline` | NASA NeoWs `/feed` | `neows` (schemas `bronze`, `silver`, `gold`; volumes `bronze.landing` e `bronze.checkpoints`) | [src/nasa_neows](src/nasa_neows) |

## 1. Estrutura

```
databricks.yml                  # definição do bundle (targets dev e prod)
resources/nasa_neows.job.yml    # job com 3 tasks encadeadas, compute serverless, diário às 06:00 (São Paulo)
src/nasa_neows/
  01_bronze_ingest.py           # API -> landing (arquivos) -> neows.bronze.neo_feed_raw (Auto Loader)
  02_silver_transform.py        # Bronze -> neows.silver.neo_approaches
  03_gold_aggregate.sql         # Silver -> neows.gold.* (só SQL)
```

Cada notebook declara suas tabelas no topo. Não há notebook de configuração compartilhada.

## 2. Como usar

### Uma vez, antes do primeiro deploy

Catálogo e schemas (já existem no workspace). Os volumes `landing` e `checkpoints` o `01_bronze_ingest` cria sozinho, com `IF NOT EXISTS`:

```sql
CREATE CATALOG IF NOT EXISTS neows;
CREATE SCHEMA IF NOT EXISTS neows.bronze;
CREATE SCHEMA IF NOT EXISTS neows.silver;
CREATE SCHEMA IF NOT EXISTS neows.gold;
```

Chave da NASA, própria e grátis (cadastro em https://api.nasa.gov, chega na hora). Ela fica no secret `nasa/api_key`, nunca no código. Sem ele, o `01_bronze_ingest` para logo no início com a instrução de como criar:

```bash
databricks secrets create-scope nasa
databricks secrets put-secret nasa api_key
```

### No dia a dia

```bash
databricks bundle validate                 # valida (target dev)
databricks bundle deploy                   # sobe para /Workspace/Users/<você>/.bundle/neows_pipeline/dev
databricks bundle run nasa_neows_pipeline  # executa o job
databricks bundle deploy -t prod           # deploy em produção
```

O host do workspace não está no `databricks.yml`: fica no perfil do `~/.databrickscfg` (ex.: `-p lakehouse`), e o arquivo é igual para todo mundo. No target `dev` o agendamento fica pausado.

### Git folder e branches

O repositório também está no workspace como **Git folder**, em `/Workspace/Users/<você>/neows_pipeline`. Ele é o código-fonte versionado (editar, `Pull`, `Commit & Push`); o Job roda a cópia que o `bundle deploy` coloca em `.bundle/neows_pipeline/<target>`. Depois de mudar o código, faça o commit e o deploy de novo.

- O trabalho vai para a branch `dev`; a `main` só recebe por pull request.
- Leia o diff antes de todo push.
- O push pelo Git folder usa a credencial GitHub do workspace (*Settings > Linked accounts*). O token precisa de acesso a este repositório, com permissão *Contents: Read and write*.

### Parâmetros

| Parâmetro | Onde | Padrão | Para quê |
|---|---|---|---|
| `start_date`, `end_date` | Job | vazios = últimos 30 dias | a fatia da API. Carga histórica: `--params start_date=2026-11-01` |
| `extrair` | Job | `sim` | `nao` pula a API e só carrega o que já está na landing |
| `top_n` | task `gold_aggregate` (`base_parameters`) | `50` | tamanho do ranking de passagens mais próximas |

Parâmetro do Job muda entre execuções e chega a todas as tasks; parâmetro da task muda entre tasks. `top_n` não pode ser do Job: parâmetro do Job vence o `base_parameters`. No Job, `extrair` vem `sim` (no sismos, `nao`): a NeoWs é rebuscada todo dia de propósito, para guardar as revisões de órbita.

```bash
databricks bundle run nasa_neows_pipeline --params start_date=2026-11-01,end_date=2026-11-30
```

## 3. A API NeoWs

**NeoWs** (*Near Earth Object Web Service*) é uma API pública da NASA com os objetos que passam perto da Terra, calculados pelo JPL (*Jet Propulsion Laboratory*). Base URL: `https://api.nasa.gov/neo/rest/v1`. Formato: JSON. Atualização: diária.

| Endpoint | Função | Uso no pipeline |
|---|---|---|
| `GET /feed?start_date&end_date` | Aproximações num intervalo de datas | **Usado** |
| `GET /neo/{asteroid_id}` | Detalhes e histórico de um asteroide | Enriquecimento futuro |
| `GET /neo/browse` | Catálogo completo, paginado | Possível dimensão de asteroides |

### O contrato do `/feed`

| | O que a API faz | Como o pipeline trata |
|---|---|---|
| janela | no máximo **8 dias inclusivos** (`end_date - start_date <= 7`). 9 dias devolve `400` | o período é quebrado em janelas de 8 dias |
| cota | 2.000 req/hora com chave própria. Saldo no header `X-Ratelimit-Remaining` | pausa de 1h quando o saldo chega a 5 |
| `429` e `5xx` | temporários | até 5 tentativas, respeitando `Retry-After` |
| `400` e `403` | data inválida ou chave inválida | falha direto: repetir não resolve |
| `links` do JSON | trazem a `api_key` em texto | mascarada (`api_key=***`) antes de gravar |
| `element_count` | total de asteroides na resposta | conferido contra o que veio de fato |

Uma janela de 8 dias por chamada dá ~46 chamadas por ano: um backfill desde 1990 cabe dentro da cota de uma hora.

### A resposta

```json
{
  "element_count": 12,
  "near_earth_objects": {
    "2026-11-20": [
      {
        "id": "3542519",
        "name": "(2010 PK9)",
        "nasa_jpl_url": "https://ssd.jpl.nasa.gov/...",
        "absolute_magnitude_h": 21.3,
        "estimated_diameter": { "meters": { "estimated_diameter_min": 110.5, "estimated_diameter_max": 247.1 } },
        "is_potentially_hazardous_asteroid": false,
        "is_sentry_object": false,
        "close_approach_data": [
          {
            "close_approach_date": "2026-11-20",
            "epoch_date_close_approach": 1795000000000,
            "relative_velocity": { "kilometers_per_second": "12.34", "kilometers_per_hour": "44424.0" },
            "miss_distance": { "astronomical": "0.05", "lunar": "19.4", "kilometers": "7480000.0" },
            "orbiting_body": "Earth"
          }
        ]
      }
    ]
  }
}
```

O que pesa no código:
- `near_earth_objects` é um **mapa** com datas nas chaves, e não uma lista: no Spark, `MapType`.
- Cada asteroide tem uma lista `close_approach_data`: são três `explode` até chegar a uma linha por aproximação.
- Velocidade e distância chegam como **texto** e viram `DOUBLE` na Silver.
- `epoch_date_close_approach` está em milissegundos desde 1970 e vira `approach_ts` em UTC.

### Os campos

| Campo | Significado |
|---|---|
| `id` | Identificador do asteroide no JPL (SPK-ID) |
| `name` | Designação, ex.: `(2010 PK9)` |
| `absolute_magnitude_h` | Brilho intrínseco: quanto menor, maior o objeto |
| `estimated_diameter` | Diâmetro mínimo e máximo **estimados** a partir da magnitude |
| `is_potentially_hazardous_asteroid` | Potencialmente perigoso: grande o bastante e com órbita que chega perto da da Terra. Pode mudar quando a órbita é refinada |
| `is_sentry_object` | Monitorado pelo sistema Sentry de risco de impacto |
| `relative_velocity` | Velocidade relativa à Terra |
| `miss_distance` | Distância mínima de passagem, em UA, distâncias lunares e km |
| `orbiting_body` | Corpo do qual o objeto se aproxima (quase sempre `Earth`) |

**Unidades:** a NeoWs usa **1 distância lunar = 384.570 km** (conferido nos dados: `kilometers / lunar` é constante; a média astronômica é ~384.400 km). 1 UA = 149.597.870,7 km.

## 4. As camadas

| Camada | Tabela | Grão | Gravação |
|---|---|---|---|
| Landing | `/Volumes/neows/bronze/landing/feed/ingestao=AAAA-MM-DD/<início>_<fim>.json` | 1 arquivo = 1 resposta da API conferida | arquivo novo por dia e janela |
| Bronze | `neows.bronze.neo_feed_raw` | 1 arquivo da landing, JSON inteiro em `raw_json` | Auto Loader, checkpoint em `checkpoints/feed` |
| Silver | `neows.silver.neo_approaches` | 1 aproximação: `(neo_id, approach_date, orbiting_body)`, na versão mais recente | `MERGE` |
| Gold | `neows.gold.neo_daily` | 1 dia | `CREATE OR REPLACE` |
| Gold | `neows.gold.neo_monthly` | 1 mês | `CREATE OR REPLACE` |
| Gold | `neows.gold.neo_closest_approaches` | as `top_n` posições de passagens mais próximas | `CREATE OR REPLACE` |

**Landing e Bronze** (as duas etapas do `01_bronze_ingest`, como no sismos)
- **Extração:** cada janela de 8 dias é buscada, conferida e só então gravada como arquivo. O arquivo é a resposta como veio, sem reprocessar o JSON. A única diferença é a `api_key` mascarada: a NeoWs devolve a chave dentro do corpo, e ela não pode parar num arquivo.
- **Caminho determinístico:** `ingestao=<dia UTC>/<início>_<fim>.json`. Arquivo que já existe é pulado: rodar de novo no mesmo dia não chama a API e não gera linha nova.
- **Uma janela que falha não interrompe as outras,** mas o notebook termina vermelho antes da carga. A execução seguinte só busca o que falta.
- **Por que uma pasta por dia de ingestão,** e não um arquivo fixo por janela como no sismos? A NASA refina órbitas, então os últimos 30 dias são rebuscados todo dia de propósito. Com caminho fixo, o Auto Loader não releria o arquivo regravado (`cloudFiles.allowOverwrites` vem desligado) e as revisões se perderiam. Por isso a Bronze cresce a cada dia, inclusive com dados repetidos: ela é o histórico do que a API dizia.
- **Carga com Auto Loader** (`trigger(availableNow=True)`), um checkpoint só para esta tabela. Lê como `text` com `wholeText`, e não como `json`: `near_earth_objects` é um mapa com datas nas chaves, e a inferência criaria uma coluna nova a cada dia. O schema explícito fica na Silver.
- `ingestion_ts` é a hora de gravação do arquivo (quando a API disse aquilo), e não a hora da carga. É ele que decide a versão mais nova na Silver.
- Recomeçar do zero: apagar a tabela **e** o checkpoint, juntos. A landing fica, e a carga seguinte relê tudo.

**Silver**
- Contrato explícito (`CREATE TABLE` com `COMMENT` em cada coluna), com Change Data Feed ligado.
- Escopo: guarda todos os corpos orbitados e as linhas implausíveis, marcadas. Quem filtra é a Gold.
- Regras de qualidade, cada uma com a contagem de linhas que viola exibida a cada execução:

  | Regra | O que acontece |
  |---|---|
  | chave sem nulo (`neo_id`, `approach_date`, `orbiting_body`) | sai da Silver |
  | velocidade relativa > 0 | fica, com `qualidade_ok = false` |
  | distância de passagem >= 0 | fica, com `qualidade_ok = false` |
  | diâmetro máximo >= mínimo | fica, com `qualidade_ok = false` |
  | uma linha por chave, e Silver = Bronze | o job falha |

  "Data não pode estar no futuro" **não** é regra aqui: aproximação futura é previsão, e é dado bom.
- Entre as várias ingestões da mesma aproximação, fica a mais recente.
- O `MERGE` só atualiza quando o `row_hash` (SHA-256 das colunas de negócio) muda. Rodar de novo sem revisão da NASA mexe em **zero linhas**. Quando há revisão, o CDF guarda o antes e o depois (`table_changes`).

**Gold** (notebook só de SQL, como o `04_gold` do curso)
- Cada tabela é um `CREATE OR REPLACE TABLE ... COMMENT '...' AS SELECT`, seguido de uma consulta de leitura. O `COMMENT` diz de onde a tabela vem e como **não** usá-la.
- Só `orbiting_body = 'Earth'` e `qualidade_ok`, escrito uma vez numa view temporária, e sempre direto da Silver (contagem de asteroides distintos não pode ser somada de uma Gold para outra).
- `neo_monthly` separa `asteroids_count` (asteroides distintos) de `approaches_count` (aproximações). `month_complete` diz se todos os dias do mês têm dado, e `mom_change_pct` só é calculado entre dois meses completos e consecutivos.
- `neo_closest_approaches` usa `dense_rank`: distâncias empatadas dividem a posição, então pode haver mais linhas que as `top_n` posições.

## 5. Conferências

Toda conferência que falha derruba o job, que fica vermelho no Databricks. Nada segue para a camada seguinte com dado errado.

| Onde | O que confere | Se falhar |
|---|---|---|
| Landing × API | `element_count` da API = asteroides que vieram na resposta | a janela não vira arquivo; job falha antes da carga |
| Landing × API | todas as datas da janela estão na resposta | a janela não vira arquivo; job falha antes da carga |
| Bronze × landing | cada arquivo da landing está na Bronze exatamente uma vez | job falha |
| Silver | chaves distintas da Bronze = linhas da Silver = chaves distintas da Silver (sem perda nem duplicata) | job falha antes da Gold |
| Silver | quantas linhas cada regra de qualidade pega | exibe; a regra decide (sai, marca ou falha) |
| Gold × Silver | soma da `neo_daily` = soma da `neo_monthly` = Silver filtrada | job falha (`assert_true`) |
| Gold × Silver | `neo_closest_approaches` tem todas as `top_n` posições (ou todas as distâncias, se forem menos) e a posição 1 é a menor distância da Silver | job falha (`assert_true`) |

Idempotência em cada etapa: a extração pelo nome fixo do arquivo (dia + janela), a Bronze pelo checkpoint do Auto Loader, a Silver pelo `MERGE` com `row_hash`. Rodar o Job duas vezes no mesmo dia: a 2ª não chama a API, não carrega linha e o `MERGE` mexe em 0 linhas.

## 6. Limitações

- **Diâmetros são estimativas,** calculados a partir da magnitude, numa faixa mínimo–máximo.
- **Aproximações futuras mudam** conforme a órbita é refinada: a Silver sempre mostra a versão mais recente.
- **A janela móvel é de 30 dias:** dias anteriores ao primeiro deploy só entram com uma carga histórica (seção 2).

## 7. Links

- Portal de APIs da NASA (seção *Asteroids - NeoWs*): https://api.nasa.gov
- CNEOS (*Center for Near Earth Object Studies*): https://cneos.jpl.nasa.gov
- Sistema Sentry: https://cneos.jpl.nasa.gov/sentry
- Auto Loader (carga da landing para a Bronze): https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/
