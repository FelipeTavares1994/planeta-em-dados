-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · Gelo marinho (Antártica e Ártico)
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_gelo_marinho_diario` | hemisferio + data | `bronze_nsidc_gelo_marinho_diario` |

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_gelo_marinho_diario (
  hemisferio                STRING    COMMENT 'sul ou norte',
  regiao_polar              STRING    COMMENT 'Antártica (sul) ou Ártico (norte)',
  data                      DATE      COMMENT 'Dia da medição por satélite',
  ano                       INT       COMMENT 'Ano',
  mes                       INT       COMMENT 'Mês',
  dia                       INT       COMMENT 'Dia do mês',
  extensao_mi_km2           DOUBLE    COMMENT 'Extensão do gelo marinho (milhões de km²): área do mar com pelo menos 15% de gelo',
  area_sem_dado_mi_km2      DOUBLE    COMMENT 'Área sem leitura do satélite naquele dia (milhões de km²)',
  arquivos_satelite         STRING    COMMENT 'Arquivos de satélite usados no cálculo do dia',
  arquivo_fonte             STRING    COMMENT 'Arquivo CSV do NSIDC de onde veio a linha',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · NSIDC Sea Ice Index v4: extensão diária do gelo marinho na Antártica e no Ártico desde 1978. Retenção de 3 meses.'
CLUSTER BY (hemisferio, data)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_gelo_marinho_diario AS t
USING (
  SELECT
    hemisferio,
    CASE hemisferio WHEN 'sul' THEN 'Antártica' WHEN 'norte' THEN 'Ártico' END   AS regiao_polar,
    make_date(TRY_CAST(year AS INT), TRY_CAST(month AS INT), TRY_CAST(day AS INT)) AS data,
    TRY_CAST(year AS INT)                         AS ano,
    TRY_CAST(month AS INT)                        AS mes,
    TRY_CAST(day AS INT)                          AS dia,
    TRY_CAST(extent AS DOUBLE)                    AS extensao_mi_km2,
    TRY_CAST(missing AS DOUBLE)                   AS area_sem_dado_mi_km2,
    NULLIF(TRIM(source_data), '')                 AS arquivos_satelite,
    arquivo_origem                                AS arquivo_fonte,
    _fonte                                        AS fonte,
    _data_carga                                   AS data_carga_bronze,
    current_timestamp()                           AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_gelo_marinho_diario)
    AND TRY_CAST(year AS INT) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY hemisferio, year, month, day ORDER BY _data_carga DESC) = 1
) AS s
ON t.hemisferio = s.hemisferio AND t.data = s.data
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_gelo_marinho_diario
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT regiao_polar, COUNT(*) AS dias, MIN(data) AS de, MAX(data) AS ate, MAX(data_carga_bronze) AS ultima_carga
FROM workspace.ftr_silver_ft__privad.silver_gelo_marinho_diario
GROUP BY ALL ORDER BY regiao_polar
