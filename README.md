# neows_pipeline

Pipeline de dados em arquitetura medalhão (bronze → silver → gold) no Databricks, empacotado como **Databricks Asset Bundle**, com dados de asteroides próximos da Terra da API **NASA NeoWs**.

| Job | Fonte | Schema | Notebooks |
|---|---|---|---|
| `nasa_neows_pipeline` | NASA NeoWs (asteroides) | `neows.bronze` · `neows.silver` · `neows.gold` | [src/nasa_neows](src/nasa_neows) |

Detalhes da API: [src/nasa_neows/README_API_NeoWs.md](src/nasa_neows/README_API_NeoWs.md).

## Estrutura

```
databricks.yml                  # definição do bundle (targets dev/prod)
resources/nasa_neows.job.yml    # job com 3 tasks encadeadas, compute serverless
src/nasa_neows/                 # notebooks 01_bronze, 02_silver, 03_gold (cada um com sua configuração no topo)
```

## Uso

```bash
databricks bundle validate                 # valida (target dev)
databricks bundle deploy                   # sobe para /Workspace/Users/<você>/neows_pipeline/dev
databricks bundle run nasa_neows_pipeline  # executa o job
databricks bundle deploy -t prod           # deploy em produção
```

## Onde os dados ficam

Fixo, sem parâmetro: catálogo `neows`, um schema por camada.

| Camada | Tabela |
|---|---|
| Bronze | `neows.bronze.neo_feed_raw` |
| Silver | `neows.silver.neo_approaches` |
| Gold | `neows.gold.neo_daily` · `neows.gold.neo_monthly` · `neows.gold.neo_closest_approaches` |

Catálogo e schemas são criados uma vez (já existem no workspace), antes do primeiro deploy:

```sql
CREATE CATALOG IF NOT EXISTS neows;
CREATE SCHEMA IF NOT EXISTS neows.bronze;
CREATE SCHEMA IF NOT EXISTS neows.silver;
CREATE SCHEMA IF NOT EXISTS neows.gold;
```

## Segredos

O job da NASA exige chave própria (grátis em https://api.nasa.gov) no secret `nasa/api_key`; sem ele, falha logo no início do `01_bronze_ingest`:

```bash
databricks secrets create-scope nasa
databricks secrets put-secret nasa api_key
```
