# neows_pipeline

Pipelines de dados em arquitetura medalhão (bronze → silver → gold) no Databricks, empacotados como **Databricks Asset Bundle**.

| Pipeline | Fonte | Schema | Notebooks |
|---|---|---|---|
| `nasa_neows_pipeline` | NASA NeoWs (asteroides) | `<catalog>.nasa_neo` | [src/nasa_neows](src/nasa_neows) |
| `open_meteo_pipeline` | Open-Meteo (clima histórico) | `<catalog>.open_meteo` | [src/open_meteo](src/open_meteo) |

Detalhes da API da NASA: [src/nasa_neows/README_API_NeoWs.md](src/nasa_neows/README_API_NeoWs.md).

## Estrutura

```
databricks.yml          # definição do bundle (targets dev/prod, variável catalog)
resources/*.job.yml     # um job por pipeline (3 tasks encadeadas, compute serverless)
src/<pipeline>/         # notebooks 00_config, 01_bronze, 02_silver, 03_gold
.github/workflows/      # deploy automático no push para main
```

## Uso

```bash
databricks bundle validate                 # valida (target dev)
databricks bundle deploy                   # sobe para /Workspace/Users/<você>/neows_pipeline/dev
databricks bundle run nasa_neows_pipeline  # executa o job
databricks bundle deploy -t prod           # deploy em produção
```

Catálogo padrão: `workspace`. Para trocar: `databricks bundle deploy --var="catalog=outro"`.

## Segredos

A NASA usa `DEMO_KEY` se não houver secret. Para usar chave própria:

```bash
databricks secrets create-scope nasa
databricks secrets put-secret nasa api_key
```
