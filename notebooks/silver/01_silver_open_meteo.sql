-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · Clima (Open-Meteo)
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_clima_atual` | cidade + data_hora_medicao | `bronze_open_meteo_atual` |
-- MAGIC | `silver_clima_diario` | cidade + data | `bronze_open_meteo_diario` |
-- MAGIC
-- MAGIC No diário, os dias de previsão são atualizados a cada carga até virarem dado medido (`eh_previsao = false`).

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_clima_atual (
  cidade                     STRING        COMMENT 'Capital brasileira',
  data_hora_medicao          TIMESTAMP_NTZ COMMENT 'Data e hora da medição, no horário local da cidade',
  temperatura_c              DOUBLE        COMMENT 'Temperatura do ar a 2 m (°C)',
  umidade_relativa_pct       DOUBLE        COMMENT 'Umidade relativa do ar a 2 m (%)',
  velocidade_vento_kmh       DOUBLE        COMMENT 'Velocidade do vento a 10 m (km/h)',
  precipitacao_mm            DOUBLE        COMMENT 'Chuva no intervalo da medição (mm)',
  intervalo_segundos         INT           COMMENT 'Duração do intervalo da medição (segundos)',
  latitude                   DOUBLE        COMMENT 'Latitude do ponto consultado',
  longitude                  DOUBLE        COMMENT 'Longitude do ponto consultado',
  elevacao_m                 DOUBLE        COMMENT 'Altitude do ponto (m)',
  fuso_horario               STRING        COMMENT 'Fuso horário (ex.: America/Sao_Paulo)',
  fuso_horario_sigla         STRING        COMMENT 'Sigla do fuso horário',
  deslocamento_utc_segundos  INT           COMMENT 'Diferença para UTC (segundos)',
  tempo_geracao_ms           DOUBLE        COMMENT 'Tempo que a API levou para gerar a resposta (ms)',
  fonte                      STRING        COMMENT 'Origem do dado',
  data_carga_bronze          TIMESTAMP     COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao           TIMESTAMP     COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · Open-Meteo: condição do tempo medida em 6 capitais, uma linha por leitura. Retenção de 3 meses.'
CLUSTER BY (cidade, data_hora_medicao)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_clima_atual AS t
USING (
  SELECT
    NULLIF(TRIM(cidade), '')                            AS cidade,
    TRY_CAST(current_time AS TIMESTAMP_NTZ)             AS data_hora_medicao,
    TRY_CAST(current_temperature_2m AS DOUBLE)          AS temperatura_c,
    TRY_CAST(current_relative_humidity_2m AS DOUBLE)    AS umidade_relativa_pct,
    TRY_CAST(current_wind_speed_10m AS DOUBLE)          AS velocidade_vento_kmh,
    TRY_CAST(current_precipitation AS DOUBLE)           AS precipitacao_mm,
    TRY_CAST(current_interval AS INT)                   AS intervalo_segundos,
    TRY_CAST(latitude AS DOUBLE)                        AS latitude,
    TRY_CAST(longitude AS DOUBLE)                       AS longitude,
    TRY_CAST(elevation AS DOUBLE)                       AS elevacao_m,
    NULLIF(TRIM(timezone), '')                          AS fuso_horario,
    NULLIF(TRIM(timezone_abbreviation), '')             AS fuso_horario_sigla,
    TRY_CAST(utc_offset_seconds AS INT)                 AS deslocamento_utc_segundos,
    TRY_CAST(generationtime_ms AS DOUBLE)               AS tempo_geracao_ms,
    _fonte                                              AS fonte,
    _data_carga                                         AS data_carga_bronze,
    current_timestamp()                                 AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_clima_atual)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY cidade, current_time ORDER BY _data_carga DESC) = 1
) AS s
ON t.cidade = s.cidade AND t.data_hora_medicao = s.data_hora_medicao
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_clima_atual
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_clima_diario (
  cidade                     STRING    COMMENT 'Capital brasileira',
  data                       DATE      COMMENT 'Dia',
  temperatura_maxima_c       DOUBLE    COMMENT 'Temperatura máxima do dia a 2 m (°C)',
  temperatura_minima_c       DOUBLE    COMMENT 'Temperatura mínima do dia a 2 m (°C)',
  precipitacao_total_mm      DOUBLE    COMMENT 'Chuva acumulada no dia (mm)',
  eh_previsao                BOOLEAN   COMMENT 'true = dia futuro (previsão) na data da carga; false = dia já medido',
  latitude                   DOUBLE    COMMENT 'Latitude do ponto consultado',
  longitude                  DOUBLE    COMMENT 'Longitude do ponto consultado',
  elevacao_m                 DOUBLE    COMMENT 'Altitude do ponto (m)',
  fuso_horario               STRING    COMMENT 'Fuso horário (ex.: America/Sao_Paulo)',
  fonte                      STRING    COMMENT 'Origem do dado',
  data_carga_bronze          TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao           TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · Open-Meteo: máxima, mínima e chuva por dia em 6 capitais (dias medidos e previsão). Retenção de 3 meses.'
CLUSTER BY (cidade, data)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_clima_diario AS t
USING (
  SELECT
    NULLIF(TRIM(cidade), '')                                     AS cidade,
    TRY_CAST(time AS DATE)                                       AS data,
    TRY_CAST(temperature_2m_max AS DOUBLE)                       AS temperatura_maxima_c,
    TRY_CAST(temperature_2m_min AS DOUBLE)                       AS temperatura_minima_c,
    TRY_CAST(precipitation_sum AS DOUBLE)                        AS precipitacao_total_mm,
    TRY_CAST(time AS DATE) > to_date(from_utc_timestamp(_data_carga, 'America/Sao_Paulo')) AS eh_previsao,
    TRY_CAST(latitude AS DOUBLE)                                 AS latitude,
    TRY_CAST(longitude AS DOUBLE)                                AS longitude,
    TRY_CAST(elevation AS DOUBLE)                                AS elevacao_m,
    NULLIF(TRIM(timezone), '')                                   AS fuso_horario,
    _fonte                                                       AS fonte,
    _data_carga                                                  AS data_carga_bronze,
    current_timestamp()                                          AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_clima_diario)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY cidade, time ORDER BY _data_carga DESC) = 1
) AS s
ON t.cidade = s.cidade AND t.data = s.data
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_clima_diario
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT 'silver_clima_atual' AS tabela, COUNT(*) AS linhas, MAX(data_carga_bronze) AS ultima_carga FROM workspace.ftr_silver_ft__privad.silver_clima_atual
UNION ALL
SELECT 'silver_clima_diario', COUNT(*), MAX(data_carga_bronze) FROM workspace.ftr_silver_ft__privad.silver_clima_diario
