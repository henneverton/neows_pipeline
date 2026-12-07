# NASA NeoWs: resumo da API

## 1. O que é

**NeoWs** (*Near Earth Object Web Service*) é uma API pública da NASA com dados de asteroides e cometas que passam perto da Terra (NEOs). Os dados vêm do JPL (*Jet Propulsion Laboratory*) e do programa de defesa planetária.

- Site: https://api.nasa.gov (seção *Asteroids - NeoWs*)
- Base URL: `https://api.nasa.gov/neo/rest/v1`
- Formato: JSON
- Atualização: diária

## 2. Autenticação

| Item | Detalhe |
|---|---|
| Tipo | API key enviada como parâmetro `api_key` |
| Chave gratuita | Cadastro em api.nasa.gov (nome e e-mail); a chave chega na hora |
| Chave de teste | `DEMO_KEY`, com limite baixo |
| Limite com chave própria | Cerca de 1.000 requisições por hora |
| Limite com `DEMO_KEY` | Cerca de 30 por hora e 50 por dia, por IP |
| Limite excedido | HTTP `429` |

**Boas práticas:** não grave a chave no código nem nas tabelas. Use *secret scope* no Databricks. No pipeline, a `source_url` do Bronze é gravada sem a chave.

## 3. Endpoints

| Endpoint | Função | Uso no pipeline |
|---|---|---|
| `GET /feed?start_date&end_date` | Asteroides com aproximação em um intervalo de datas | **Usado** (ingestão principal) |
| `GET /feed/today` | Aproximações do dia atual | Opcional |
| `GET /neo/{asteroid_id}` | Detalhes de um asteroide (inclui histórico de órbita e aproximações) | Enriquecimento futuro |
| `GET /neo/browse` | Catálogo completo, paginado | Carga inicial da dimensão de asteroides |

### Restrições do `/feed`

- Intervalo máximo de **7 dias** por chamada. Períodos maiores exigem várias janelas.
- Datas no formato `YYYY-MM-DD`.
- Sem `end_date`, a API assume 7 dias após `start_date`.

## 4. Estrutura da resposta (`/feed`)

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
        "estimated_diameter": {
          "meters": { "estimated_diameter_min": 110.5, "estimated_diameter_max": 247.1 }
        },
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

**Pontos de atenção:**
- `near_earth_objects` é um **mapa** cujas chaves são datas, não uma lista. Isso exige `MapType` no Spark.
- Cada asteroide tem uma **lista** `close_approach_data`, então são necessários dois níveis de `explode`.
- Velocidade e distância chegam como **string** e precisam de `cast` para `double`.
- O mesmo asteroide pode aparecer em janelas sobrepostas, então a deduplicação é necessária.

## 5. Principais campos

| Campo | Significado |
|---|---|
| `id` | Identificador do asteroide (SPK-ID) |
| `name` | Designação (ex.: `(2010 PK9)`) |
| `absolute_magnitude_h` | Brilho intrínseco; quanto menor, maior o objeto |
| `estimated_diameter` | Diâmetro mín/máx estimado, em km, m, milhas e pés |
| `is_potentially_hazardous_asteroid` | Marcado como potencialmente perigoso (diâmetro grande e órbita próxima da Terra) |
| `is_sentry_object` | Monitorado pelo sistema Sentry de risco de impacto |
| `close_approach_date` | Data da aproximação |
| `relative_velocity` | Velocidade relativa à Terra (km/s e km/h) |
| `miss_distance` | Distância mínima de passagem em UA, distâncias lunares e km |
| `orbiting_body` | Corpo celeste da aproximação (normalmente `Earth`) |

**Unidades úteis:** 1 distância lunar ≈ 384.400 km. 1 UA (unidade astronômica) ≈ 149,6 milhões de km.

## 6. Arquitetura do pipeline (medalhão)

| Camada | Tabela | Conteúdo |
|---|---|---|
| **Bronze** | `bronze_neo_feed_raw` | JSON bruto por janela de 7 dias, com `ingestion_ts` e `batch_id`. Append-only. |
| **Silver** | `silver_neo_approaches` | Uma linha por asteroide e aproximação, com tipos corretos, validações e `MERGE` idempotente. |
| **Gold** | `gold_neo_daily` | Asteroides, perigosos, velocidade máxima, menor distância e maior diâmetro por dia |
| **Gold** | `gold_neo_monthly` | Resumo mensal, % de perigosos e variação mês a mês |
| **Gold** | `gold_neo_closest_approaches` | Top 50 passagens mais próximas da Terra |

### Regras de qualidade na Silver

- `neo_id` e `approach_date` não podem ser nulos.
- Velocidade maior que 0.
- Distância maior ou igual a 0.
- Diâmetro máximo maior ou igual ao mínimo.
- Deduplicação por `neo_id + approach_date + orbiting_body`, mantendo a ingestão mais recente.

## 7. Limitações e cuidados

- **Limite de requisições:** use chave própria e `sleep` e retry em caso de `429`.
- **Janela de 7 dias:** backfills longos geram muitas chamadas (1 ano ≈ 53 chamadas).
- **Diâmetros são estimativas,** calculados a partir da magnitude.
- **Dados futuros mudam:** previsões de aproximações podem ser refinadas, e por isso o `MERGE` atualiza registros existentes.
- **Campos como string:** velocidade e distância precisam de conversão explícita.

## 8. Ideias de análise

- Quantos asteroides passam por mês e há sazonalidade?
- Qual a proporção de objetos potencialmente perigosos?
- Quais foram as passagens mais próximas já registradas?
- Existe relação entre tamanho e velocidade?
- Enriquecer com a **DONKI** (tempestades solares) para um projeto de clima espacial.

## 9. Links úteis

- Portal de APIs da NASA: https://api.nasa.gov
- Documentação do NeoWs: https://api.nasa.gov (seção *Asteroids NeoWs*)
- CNEOS (Center for Near Earth Object Studies): https://cneos.jpl.nasa.gov
- Sistema Sentry: https://cneos.jpl.nasa.gov/sentry
