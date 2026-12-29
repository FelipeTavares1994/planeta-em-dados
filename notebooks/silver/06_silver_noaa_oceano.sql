-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · Temperatura do oceano (NOAA)
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_temperatura_oceano` | ano | `bronze_noaa_temperatura_oceano` |
-- MAGIC
-- MAGIC Na API da NOAA a anomalia vem no campo `departure` (diferença para a média 1901-2000).

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_temperatura_oceano (
  ano                       INT       COMMENT 'Ano (média de janeiro a dezembro)',
  anomalia_c                DOUBLE    COMMENT 'Diferença da temperatura média do oceano global para a média do período base (°C)',
  unidade                   STRING    COMMENT 'Unidade informada pela NOAA',
  periodo_base              STRING    COMMENT 'Período usado como referência (1901-2000)',
  titulo_serie              STRING    COMMENT 'Título da série na NOAA',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · NOAA Climate at a Glance: anomalia anual da temperatura do oceano global vs 1901-2000, desde 1880. Retenção de 3 meses.'
CLUSTER BY (ano)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_temperatura_oceano AS t
USING (
  SELECT
    TRY_CAST(LEFT(periodo, 4) AS INT)               AS ano,
    TRY_CAST(departure AS DOUBLE)                   AS anomalia_c,
    NULLIF(TRIM(description_units), '')             AS unidade,
    NULLIF(TRIM(description_base_period), '')       AS periodo_base,
    NULLIF(TRIM(description_title), '')             AS titulo_serie,
    _fonte                                          AS fonte,
    _data_carga                                     AS data_carga_bronze,
    current_timestamp()                             AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_temperatura_oceano)
    AND TRY_CAST(LEFT(periodo, 4) AS INT) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY periodo ORDER BY _data_carga DESC) = 1
) AS s
ON t.ano = s.ano
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_temperatura_oceano
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT COUNT(*) AS anos, MIN(ano) AS de, MAX(ano) AS ate, MAX(data_carga_bronze) AS ultima_carga
FROM workspace.ftr_silver_ft__privad.silver_temperatura_oceano
