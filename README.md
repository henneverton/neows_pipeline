# neows_pipeline

Pipeline de dados em arquitetura medalhão (bronze → silver → gold) no Databricks, empacotado como **Databricks Asset Bundle**, com dados de asteroides próximos da Terra da API **NASA NeoWs**.

| Job | Fonte | Schema | Notebooks |
|---|---|---|---|
| `nasa_neows_pipeline` | NASA NeoWs (asteroides) | `<catalog>.nasa_neo` | [src/nasa_neows](src/nasa_neows) |

Detalhes da API: [src/nasa_neows/README_API_NeoWs.md](src/nasa_neows/README_API_NeoWs.md).

## Estrutura

```
databricks.yml                  # definição do bundle (targets dev/prod, variável catalog)
resources/nasa_neows.job.yml    # job com 3 tasks encadeadas, compute serverless
src/nasa_neows/                 # notebooks 00_config, 01_bronze, 02_silver, 03_gold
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

O job da NASA exige chave própria (grátis em https://api.nasa.gov) no secret `nasa/api_key`; sem ele, falha logo no `00_config`:

```bash
databricks secrets create-scope nasa
databricks secrets put-secret nasa api_key
```
