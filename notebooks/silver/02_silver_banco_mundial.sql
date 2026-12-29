-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · Banco Mundial (países, floresta e PIB)
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_paises` | codigo_iso3 | `bronze_banco_mundial_paises` |
-- MAGIC | `silver_indicadores_paises` | codigo_indicador + codigo_pais_bm + ano | `bronze_banco_mundial_indicadores` |
-- MAGIC
-- MAGIC Indicadores: `AG.LND.FRST.K2` floresta (km²), `AG.LND.FRST.ZS` floresta (% do território), `NY.GDP.MKTP.CD` PIB (US$ correntes).

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_paises (
  codigo_iso3                   STRING    COMMENT 'Código do país no Banco Mundial (ISO 3166-1 alfa-3 para países)',
  codigo_iso2                   STRING    COMMENT 'Código de 2 letras',
  nome_pais                     STRING    COMMENT 'Nome do país ou agregado (em inglês, como vem da API)',
  eh_agregado                   BOOLEAN   COMMENT 'true = grupo de países (ex.: World, regiões); false = país',
  regiao_id                     STRING    COMMENT 'Código da região',
  regiao                        STRING    COMMENT 'Região geográfica',
  regiao_iso2                   STRING    COMMENT 'Código de 2 letras da região',
  regiao_administrativa_id      STRING    COMMENT 'Código da região administrativa (países em desenvolvimento)',
  regiao_administrativa         STRING    COMMENT 'Região administrativa',
  regiao_administrativa_iso2    STRING    COMMENT 'Código de 2 letras da região administrativa',
  nivel_renda_id                STRING    COMMENT 'Código do nível de renda',
  nivel_renda                   STRING    COMMENT 'Nível de renda (classificação do Banco Mundial)',
  nivel_renda_iso2              STRING    COMMENT 'Código de 2 letras do nível de renda',
  tipo_emprestimo_id            STRING    COMMENT 'Código do tipo de empréstimo',
  tipo_emprestimo               STRING    COMMENT 'Tipo de empréstimo (IBRD, IDA, Blend)',
  tipo_emprestimo_iso2          STRING    COMMENT 'Código de 2 letras do tipo de empréstimo',
  capital                       STRING    COMMENT 'Capital do país',
  latitude                      DOUBLE    COMMENT 'Latitude da capital',
  longitude                     DOUBLE    COMMENT 'Longitude da capital',
  fonte                         STRING    COMMENT 'Origem do dado',
  data_carga_bronze             TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao              TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · Banco Mundial: países e agregados com região, renda, capital e coordenadas. Retenção de 3 meses.'
CLUSTER BY (codigo_iso3)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_paises AS t
USING (
  SELECT
    NULLIF(TRIM(id), '')                           AS codigo_iso3,
    NULLIF(TRIM(iso2code), '')                     AS codigo_iso2,
    NULLIF(TRIM(name), '')                         AS nome_pais,
    TRIM(region_value) = 'Aggregates'              AS eh_agregado,
    NULLIF(TRIM(region_id), '')                    AS regiao_id,
    NULLIF(TRIM(region_value), '')                 AS regiao,
    NULLIF(TRIM(region_iso2code), '')              AS regiao_iso2,
    NULLIF(TRIM(adminregion_id), '')               AS regiao_administrativa_id,
    NULLIF(TRIM(adminregion_value), '')            AS regiao_administrativa,
    NULLIF(TRIM(adminregion_iso2code), '')         AS regiao_administrativa_iso2,
    NULLIF(TRIM(incomelevel_id), '')               AS nivel_renda_id,
    NULLIF(TRIM(incomelevel_value), '')            AS nivel_renda,
    NULLIF(TRIM(incomelevel_iso2code), '')         AS nivel_renda_iso2,
    NULLIF(TRIM(lendingtype_id), '')               AS tipo_emprestimo_id,
    NULLIF(TRIM(lendingtype_value), '')            AS tipo_emprestimo,
    NULLIF(TRIM(lendingtype_iso2code), '')         AS tipo_emprestimo_iso2,
    NULLIF(TRIM(capitalcity), '')                  AS capital,
    TRY_CAST(NULLIF(TRIM(latitude), '') AS DOUBLE)  AS latitude,
    TRY_CAST(NULLIF(TRIM(longitude), '') AS DOUBLE) AS longitude,
    _fonte                                         AS fonte,
    _data_carga                                    AS data_carga_bronze,
    current_timestamp()                            AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_paises
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_paises)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_paises)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY _data_carga DESC) = 1
) AS s
ON t.codigo_iso3 = s.codigo_iso3
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_paises
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_indicadores_paises (
  codigo_indicador          STRING    COMMENT 'Código do indicador (AG.LND.FRST.K2, AG.LND.FRST.ZS, NY.GDP.MKTP.CD)',
  nome_indicador            STRING    COMMENT 'Nome do indicador (em inglês, como vem da API)',
  codigo_pais_bm            STRING    COMMENT 'Código do país/agregado na API do Banco Mundial',
  codigo_iso3               STRING    COMMENT 'Código ISO de 3 letras (vazio para alguns agregados)',
  nome_pais                 STRING    COMMENT 'Nome do país ou agregado (em inglês)',
  ano                       INT       COMMENT 'Ano de referência',
  valor                     DOUBLE    COMMENT 'Valor do indicador (km², % ou US$, conforme o indicador)',
  unidade                   STRING    COMMENT 'Unidade informada pela API (quase sempre vazia)',
  status_observacao         STRING    COMMENT 'Observação sobre o dado (estimado, provisório...)',
  casas_decimais            INT       COMMENT 'Casas decimais sugeridas pelo Banco Mundial',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · Banco Mundial: floresta (km² e %) e PIB (US$) por país e ano desde 1960. Retenção de 3 meses.'
CLUSTER BY (codigo_indicador, codigo_iso3, ano)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_indicadores_paises AS t
USING (
  SELECT
    NULLIF(TRIM(indicator_id), '')                   AS codigo_indicador,
    NULLIF(TRIM(indicator_value), '')                AS nome_indicador,
    NULLIF(TRIM(country_id), '')                     AS codigo_pais_bm,
    NULLIF(TRIM(countryiso3code), '')                AS codigo_iso3,
    NULLIF(TRIM(country_value), '')                  AS nome_pais,
    TRY_CAST(date AS INT)                            AS ano,
    TRY_CAST(NULLIF(TRIM(value), '') AS DOUBLE)      AS valor,
    NULLIF(TRIM(unit), '')                           AS unidade,
    NULLIF(TRIM(obs_status), '')                     AS status_observacao,
    TRY_CAST(decimal AS INT)                         AS casas_decimais,
    _fonte                                           AS fonte,
    _data_carga                                      AS data_carga_bronze,
    current_timestamp()                              AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_indicadores_paises)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY indicator_id, country_id, date ORDER BY _data_carga DESC) = 1
) AS s
ON t.codigo_indicador = s.codigo_indicador AND t.codigo_pais_bm = s.codigo_pais_bm AND t.ano = s.ano
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_indicadores_paises
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT 'silver_paises' AS tabela, COUNT(*) AS linhas, MAX(data_carga_bronze) AS ultima_carga FROM workspace.ftr_silver_ft__privad.silver_paises
UNION ALL
SELECT 'silver_indicadores_paises', COUNT(*), MAX(data_carga_bronze) FROM workspace.ftr_silver_ft__privad.silver_indicadores_paises
