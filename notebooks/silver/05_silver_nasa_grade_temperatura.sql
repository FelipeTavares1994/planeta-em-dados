-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · NASA GISTEMP em grade (mapa de temperatura)
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_temperatura_grade` | data_referencia + latitude + longitude | `bronze_nasa_gistemp_grade` |
-- MAGIC
-- MAGIC A bronze da grade só recebe carga nova aos domingos; nos outros dias este notebook não encontra carga nova e termina rápido.

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_temperatura_grade (
  data_referencia           DATE      COMMENT 'Mês de referência (a NASA marca o dia 15 de cada mês)',
  ano                       INT       COMMENT 'Ano',
  mes                       INT       COMMENT 'Mês',
  latitude                  DOUBLE    COMMENT 'Latitude do centro da célula de 2° x 2°',
  longitude                 DOUBLE    COMMENT 'Longitude do centro da célula de 2° x 2°',
  anomalia_c                DOUBLE    COMMENT 'Diferença da temperatura do mês para a média 1951-1980 naquela célula (°C)',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · NASA GISTEMP v4 em grade de 2°: anomalia mensal da temperatura (terra + oceano) por célula, desde 1950. Retenção de 3 meses.'
CLUSTER BY (ano, latitude, longitude)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_temperatura_grade AS t
USING (
  SELECT
    to_date(time)                     AS data_referencia,
    year(to_date(time))               AS ano,
    month(to_date(time))              AS mes,
    TRY_CAST(lat AS DOUBLE)           AS latitude,
    TRY_CAST(lon AS DOUBLE)           AS longitude,
    TRY_CAST(tempanomaly AS DOUBLE)   AS anomalia_c,
    _fonte                            AS fonte,
    _data_carga                       AS data_carga_bronze,
    current_timestamp()               AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_temperatura_grade)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY time, lat, lon ORDER BY _data_carga DESC) = 1
) AS s
ON t.data_referencia = s.data_referencia AND t.latitude = s.latitude AND t.longitude = s.longitude
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_temperatura_grade
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT COUNT(*) AS linhas, MIN(data_referencia) AS de, MAX(data_referencia) AS ate, MAX(data_carga_bronze) AS ultima_carga
FROM workspace.ftr_silver_ft__privad.silver_temperatura_grade
