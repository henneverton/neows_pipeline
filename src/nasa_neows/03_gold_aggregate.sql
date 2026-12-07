-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03_gold_aggregate · da Silver para os indicadores de asteroides
-- MAGIC
-- MAGIC **neows_pipeline · NASA NeoWs (asteroides próximos da Terra) · camada Gold** · notebook só de SQL
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Parâmetros** | `top_n` (padrão 50): parâmetro da task, tamanho do ranking de passagens mais próximas |
-- MAGIC | **Entra** | `neows.silver.neo_approaches` |
-- MAGIC | **Sai** | `neows.gold.neo_daily` · 1 linha por dia |
-- MAGIC | | `neows.gold.neo_monthly` · 1 linha por mês |
-- MAGIC | | `neows.gold.neo_closest_approaches` · as `top_n` posições de passagens mais próximas |
-- MAGIC | **Filtro** | só `orbiting_body = 'Earth'` e `qualidade_ok`: a Silver guarda tudo, o filtro mora aqui |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: as Gold são recalculadas inteiras a cada execução, **direto da Silver** |
-- MAGIC
-- MAGIC A pergunta: **quantos asteroides passam perto da Terra, quantos são perigosos, quão rápido e quão perto.**
-- MAGIC
-- MAGIC | Tabela | Grão | Responde |
-- MAGIC |---|---|---|
-- MAGIC | `neo_daily` | dia | quantos passam, quantos perigosos, quão rápido e quão perto |
-- MAGIC | `neo_monthly` | mês | o mesmo por mês, com % de perigosos e variação vs. mês anterior |
-- MAGIC | `neo_closest_approaches` | aproximação | ranking das passagens mais próximas da Terra |
-- MAGIC
-- MAGIC **Por que recalcular inteira**, se na Bronze e na Silver a gente fez de tudo para não reprocessar? Porque a Gold
-- MAGIC é **pequena** e **derivada**: tudo o que ela tem dá para refazer a partir da Silver. Na Bronze, reescrever
-- MAGIC jogaria fora o histórico. Aqui, não há o que perder, e o Delta guarda as versões anteriores mesmo assim.
-- MAGIC
-- MAGIC **Por que direto da Silver**: Gold calculada a partir de outra Gold soma contagens que não podem ser somadas
-- MAGIC (asteroides distintos por dia não somam asteroides distintos no mês).

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS neows.gold;

-- Parâmetro da task (base_parameters no job): só a Gold lê, por isso não é parâmetro do Job.
CREATE WIDGET TEXT top_n DEFAULT '50';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 0 · Escopo, escrito uma vez
-- MAGIC A view temporária guarda o filtro da pergunta. As três tabelas e a conferência leem dela: se o escopo mudar,
-- MAGIC muda num lugar só, e a conferência compara com exatamente o que as tabelas usaram.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW silver_escopo AS
SELECT *
FROM neows.silver.neo_approaches
WHERE orbiting_body = 'Earth' AND qualidade_ok;

SELECT count(*) AS aproximacoes, count(DISTINCT neo_id) AS asteroides,
       min(approach_date) AS primeiro_dia, max(approach_date) AS ultimo_dia
FROM silver_escopo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Por dia
-- MAGIC A chave da Silver é `(neo_id, approach_date, orbiting_body)`: num dia, cada asteroide aparece uma vez só com a
-- MAGIC Terra, então aqui asteroides = aproximações. `count_if` conta as linhas em que a condição é verdadeira.

-- COMMAND ----------

CREATE OR REPLACE TABLE neows.gold.neo_daily
COMMENT 'Aproximações de asteroides com a Terra por dia (UTC). Origem: neows.silver.neo_approaches, orbiting_body = Earth e qualidade_ok'
AS
SELECT approach_date,
       count(DISTINCT neo_id)              AS asteroids_count,
       count_if(is_hazardous)              AS hazardous_count,
       round(max(velocity_km_s), 2)        AS max_velocity_km_s,
       round(avg(velocity_km_s), 2)        AS avg_velocity_km_s,
       round(min(miss_distance_lunar), 2)  AS closest_miss_lunar,
       round(max(diameter_max_m), 1)       AS largest_diameter_m
FROM silver_escopo
GROUP BY ALL
ORDER BY approach_date;

SELECT * FROM neows.gold.neo_daily ORDER BY approach_date DESC LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Por mês, direto da Silver
-- MAGIC - `asteroids_count` conta asteroides **distintos** no mês; `approaches_count` conta aproximações. Um asteroide que
-- MAGIC   passa duas vezes no mês conta 1 no primeiro e 2 no segundo.
-- MAGIC - O percentual de perigosos é **dentro do mês**: perigosos distintos sobre asteroides distintos.
-- MAGIC - O job busca uma janela móvel de 30 dias, então o primeiro e o último mês podem estar incompletos.
-- MAGIC   `month_complete` diz se todos os dias do mês têm dado, e `mom_change_pct` só é calculado entre dois meses
-- MAGIC   completos e consecutivos. Variação contra mês incompleto é queda ou alta que não existe.
-- MAGIC - `lag(...) OVER (ORDER BY month)` traz para cada linha o valor do mês anterior, sem colapsar o resultado.

-- COMMAND ----------

CREATE OR REPLACE TABLE neows.gold.neo_monthly
COMMENT 'Asteroides por mês (UTC). asteroids_count = asteroides distintos; approaches_count = aproximações. Meses com month_complete = false têm dias faltando e não devem ser comparados; mom_change_pct só existe entre dois meses completos e consecutivos. Origem: neows.silver.neo_approaches, orbiting_body = Earth e qualidade_ok'
AS
WITH por_mes AS (
  SELECT CAST(date_trunc('MONTH', approach_date) AS DATE)                 AS month,
         count(DISTINCT neo_id)                                           AS asteroids_count,
         count(*)                                                         AS approaches_count,
         count(DISTINCT CASE WHEN is_hazardous THEN neo_id END)           AS hazardous_count,
         max(velocity_km_s)                                               AS max_velocity_km_s,
         min(miss_distance_lunar)                                         AS closest_miss_lunar,
         max(diameter_max_m)                                              AS largest_diameter_m,
         count(DISTINCT approach_date)                                    AS days_with_data
  FROM silver_escopo
  GROUP BY ALL
),
completo AS (
  SELECT *,
         day(last_day(month))                                             AS days_in_month,
         days_with_data = day(last_day(month))                            AS month_complete,
         round(100 * hazardous_count / asteroids_count, 2)                AS hazardous_pct
  FROM por_mes
),
anterior AS (
  SELECT *,
         lag(month)           OVER (ORDER BY month)                       AS prev_month,
         lag(month_complete)  OVER (ORDER BY month)                       AS prev_month_complete,
         lag(asteroids_count) OVER (ORDER BY month)                       AS prev_month_count
  FROM completo
)
SELECT month, asteroids_count, approaches_count, hazardous_count, max_velocity_km_s, closest_miss_lunar,
       largest_diameter_m, days_with_data, days_in_month, month_complete, hazardous_pct, prev_month_count,
       CASE WHEN month_complete AND prev_month_complete AND prev_month = add_months(month, -1)
            THEN round(100 * (asteroids_count - prev_month_count) / prev_month_count, 2)
       END                                                                AS mom_change_pct
FROM anterior
ORDER BY month;

SELECT * FROM neows.gold.neo_monthly ORDER BY month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · As passagens mais próximas
-- MAGIC `dense_rank` dá a mesma posição a distâncias empatadas, sem pular a seguinte: a tabela tem as `top_n`
-- MAGIC **posições**, e pode ter mais de `top_n` linhas se houver empate. O `:top_n` lê o widget, que no Job vem do
-- MAGIC `base_parameters` da task.

-- COMMAND ----------

CREATE OR REPLACE TABLE neows.gold.neo_closest_approaches
COMMENT 'As top_n posições (parâmetro da task, padrão 50) de passagens mais próximas da Terra no período carregado. Usa dense_rank: distâncias empatadas dividem a posição, então pode haver mais linhas que posições. Origem: neows.silver.neo_approaches, orbiting_body = Earth e qualidade_ok'
AS
SELECT rank_closest, neo_name, approach_date, miss_distance_km, miss_distance_lunar,
       velocity_km_s, diameter_avg_m, is_hazardous, jpl_url
FROM (
  SELECT *, dense_rank() OVER (ORDER BY miss_distance_km) AS rank_closest
  FROM silver_escopo
)
WHERE rank_closest <= CAST(:top_n AS INT)
ORDER BY rank_closest;

SELECT * FROM neows.gold.neo_closest_approaches ORDER BY rank_closest LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Conferência das três Gold contra a Silver
-- MAGIC - **Diária e mensal** repartem as mesmas aproximações de jeitos diferentes: a soma de cada uma tem que bater
-- MAGIC   com a Silver filtrada.
-- MAGIC - **Ranking** não tem soma: confere-se que ele tem todas as posições pedidas (ou todas as distâncias que
-- MAGIC   existem, se forem menos que `top_n`) e que a posição 1 é mesmo a menor distância da Silver.
-- MAGIC
-- MAGIC `assert_true` derruba a célula quando a condição é falsa: diferença aqui deixa o job **vermelho**.

-- COMMAND ----------

WITH c AS (
  SELECT (SELECT count(*)                         FROM silver_escopo)                        AS silver,
         (SELECT sum(asteroids_count)             FROM neows.gold.neo_daily)                 AS daily,
         (SELECT sum(approaches_count)            FROM neows.gold.neo_monthly)               AS monthly,
         (SELECT count(DISTINCT rank_closest)     FROM neows.gold.neo_closest_approaches)    AS closest_posicoes,
         (SELECT least(CAST(:top_n AS INT), count(DISTINCT miss_distance_km)) FROM silver_escopo) AS posicoes_esperadas,
         (SELECT min(miss_distance_km)            FROM neows.gold.neo_closest_approaches
                                                  WHERE rank_closest = 1)                    AS closest_1_km,
         (SELECT min(miss_distance_km)            FROM silver_escopo)                        AS silver_min_km
)
SELECT *,
       assert_true(daily = silver AND monthly = silver
                   AND closest_posicoes = posicoes_esperadas AND closest_1_km = silver_min_km,
                   'Gold não bate com a Silver') AS falha_se_diferente
FROM c;
