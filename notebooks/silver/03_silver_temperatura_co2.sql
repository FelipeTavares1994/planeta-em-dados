-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Prata · Temperatura do planeta e CO₂
-- MAGIC
-- MAGIC | Tabela | Chave | Origem |
-- MAGIC |---|---|---|
-- MAGIC | `silver_temperatura_global` | ano | `bronze_nasa_gistemp_global` (anomalia °C vs 1951-1980; `***` vira NULL) |
-- MAGIC | `silver_co2_atmosfera` | ano | `bronze_noaa_co2_mauna_loa` |
-- MAGIC | `silver_emissoes_paises` | pais + ano | `bronze_owid_co2` (todas as 79 colunas, traduzidas) |
-- MAGIC
-- MAGIC Unidades no `silver_emissoes_paises` (do Our World in Data): `_mi_t` = milhões de toneladas; `_t` = toneladas por pessoa;
-- MAGIC `_co2eq` = equivalente em CO₂; `pct_mundo_` = % do total mundial; `aquecimento_..._c` = °C de aquecimento causado;
-- MAGIC `_kg_usd` = kg por dólar internacional de PIB; `_kg_kwh` = kg por kWh de energia.

-- COMMAND ----------

-- MAGIC %run ./00_config_silver

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_temperatura_global (
  ano                       INT       COMMENT 'Ano',
  anomalia_jan_c            DOUBLE    COMMENT 'Janeiro: diferença para a média 1951-1980 (°C)',
  anomalia_fev_c            DOUBLE    COMMENT 'Fevereiro (°C)',
  anomalia_mar_c            DOUBLE    COMMENT 'Março (°C)',
  anomalia_abr_c            DOUBLE    COMMENT 'Abril (°C)',
  anomalia_mai_c            DOUBLE    COMMENT 'Maio (°C)',
  anomalia_jun_c            DOUBLE    COMMENT 'Junho (°C)',
  anomalia_jul_c            DOUBLE    COMMENT 'Julho (°C)',
  anomalia_ago_c            DOUBLE    COMMENT 'Agosto (°C)',
  anomalia_set_c            DOUBLE    COMMENT 'Setembro (°C)',
  anomalia_out_c            DOUBLE    COMMENT 'Outubro (°C)',
  anomalia_nov_c            DOUBLE    COMMENT 'Novembro (°C)',
  anomalia_dez_c            DOUBLE    COMMENT 'Dezembro (°C)',
  anomalia_anual_c          DOUBLE    COMMENT 'Média de janeiro a dezembro (J-D) (°C); NULL se o ano não terminou',
  anomalia_dez_nov_c        DOUBLE    COMMENT 'Média de dezembro do ano anterior a novembro (D-N) (°C)',
  anomalia_dez_fev_c        DOUBLE    COMMENT 'Verão no hemisfério norte: dez-fev (DJF) (°C)',
  anomalia_mar_mai_c        DOUBLE    COMMENT 'Mar-mai (MAM) (°C)',
  anomalia_jun_ago_c        DOUBLE    COMMENT 'Jun-ago (JJA) (°C)',
  anomalia_set_nov_c        DOUBLE    COMMENT 'Set-nov (SON) (°C)',
  ano_completo              BOOLEAN   COMMENT 'true = os 12 meses já têm dado',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · NASA GISTEMP v4: anomalia da temperatura média global (terra + oceano) vs 1951-1980, por mês, estação e ano, desde 1880. Retenção de 3 meses.'
CLUSTER BY (ano)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_temperatura_global AS t
USING (
  SELECT
    TRY_CAST(year AS INT)    AS ano,
    TRY_CAST(jan AS DOUBLE)  AS anomalia_jan_c,
    TRY_CAST(feb AS DOUBLE)  AS anomalia_fev_c,
    TRY_CAST(mar AS DOUBLE)  AS anomalia_mar_c,
    TRY_CAST(apr AS DOUBLE)  AS anomalia_abr_c,
    TRY_CAST(may AS DOUBLE)  AS anomalia_mai_c,
    TRY_CAST(jun AS DOUBLE)  AS anomalia_jun_c,
    TRY_CAST(jul AS DOUBLE)  AS anomalia_jul_c,
    TRY_CAST(aug AS DOUBLE)  AS anomalia_ago_c,
    TRY_CAST(sep AS DOUBLE)  AS anomalia_set_c,
    TRY_CAST(oct AS DOUBLE)  AS anomalia_out_c,
    TRY_CAST(nov AS DOUBLE)  AS anomalia_nov_c,
    TRY_CAST(dec AS DOUBLE)  AS anomalia_dez_c,
    TRY_CAST(j_d AS DOUBLE)  AS anomalia_anual_c,
    TRY_CAST(d_n AS DOUBLE)  AS anomalia_dez_nov_c,
    TRY_CAST(djf AS DOUBLE)  AS anomalia_dez_fev_c,
    TRY_CAST(mam AS DOUBLE)  AS anomalia_mar_mai_c,
    TRY_CAST(jja AS DOUBLE)  AS anomalia_jun_ago_c,
    TRY_CAST(son AS DOUBLE)  AS anomalia_set_nov_c,
    TRY_CAST(dec AS DOUBLE) IS NOT NULL AND TRY_CAST(j_d AS DOUBLE) IS NOT NULL AS ano_completo,
    _fonte                   AS fonte,
    _data_carga              AS data_carga_bronze,
    current_timestamp()      AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_temperatura_global)
    AND TRY_CAST(year AS INT) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY year ORDER BY _data_carga DESC) = 1
) AS s
ON t.ano = s.ano
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_temperatura_global
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_co2_atmosfera (
  ano                       INT       COMMENT 'Ano',
  co2_medio_ppm             DOUBLE    COMMENT 'Concentração média anual de CO₂ no ar em Mauna Loa, Havaí (partes por milhão)',
  incerteza_ppm             DOUBLE    COMMENT 'Incerteza da média anual (ppm)',
  fonte                     STRING    COMMENT 'Origem do dado',
  data_carga_bronze         TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao          TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · NOAA GML: CO₂ médio anual na atmosfera (Mauna Loa) desde 1959. Retenção de 3 meses.'
CLUSTER BY (ano)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_co2_atmosfera AS t
USING (
  SELECT
    TRY_CAST(year AS INT)     AS ano,
    TRY_CAST(mean AS DOUBLE)  AS co2_medio_ppm,
    TRY_CAST(unc AS DOUBLE)   AS incerteza_ppm,
    _fonte                    AS fonte,
    _data_carga               AS data_carga_bronze,
    current_timestamp()       AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_co2_atmosfera)
    AND TRY_CAST(year AS INT) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY year ORDER BY _data_carga DESC) = 1
) AS s
ON t.ano = s.ano
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_co2_atmosfera
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS workspace.ftr_silver_ft__privad.silver_emissoes_paises (
  pais                                     STRING  COMMENT 'País ou agregado (em inglês, como vem do Our World in Data)',
  ano                                      INT     COMMENT 'Ano',
  codigo_iso3                              STRING  COMMENT 'Código ISO de 3 letras; NULL ou OWID_* para agregados',
  eh_agregado                              BOOLEAN COMMENT 'true = continente, grupo de renda ou mundo; false = país',
  populacao                                BIGINT  COMMENT 'População',
  pib_dolar_internacional                  DOUBLE  COMMENT 'PIB em dólares internacionais (paridade de poder de compra, preços de 2011)',
  consumo_energia_primaria_twh             DOUBLE  COMMENT 'Consumo de energia primária (TWh)',
  energia_por_pessoa_kwh                   DOUBLE  COMMENT 'Energia primária por pessoa (kWh)',
  energia_por_pib_kwh_usd                  DOUBLE  COMMENT 'Energia primária por dólar de PIB (kWh)',
  co2_mi_t                                 DOUBLE  COMMENT 'CO₂ emitido (sem mudança no uso da terra), milhões de t',
  co2_por_pessoa_t                         DOUBLE  COMMENT 'CO₂ por pessoa (t)',
  co2_por_pib_kg_usd                       DOUBLE  COMMENT 'CO₂ por dólar de PIB (kg)',
  co2_por_energia_kg_kwh                   DOUBLE  COMMENT 'CO₂ por kWh de energia primária (kg)',
  co2_crescimento_mi_t                     DOUBLE  COMMENT 'Variação do CO₂ em relação ao ano anterior (milhões de t)',
  co2_crescimento_pct                      DOUBLE  COMMENT 'Variação do CO₂ em relação ao ano anterior (%)',
  co2_acumulado_mi_t                       DOUBLE  COMMENT 'CO₂ acumulado desde o início da série (milhões de t)',
  co2_com_uso_terra_mi_t                   DOUBLE  COMMENT 'CO₂ incluindo mudança no uso da terra (milhões de t)',
  co2_com_uso_terra_por_pessoa_t           DOUBLE  COMMENT 'CO₂ com uso da terra por pessoa (t)',
  co2_com_uso_terra_por_pib_kg_usd         DOUBLE  COMMENT 'CO₂ com uso da terra por dólar de PIB (kg)',
  co2_com_uso_terra_por_energia_kg_kwh     DOUBLE  COMMENT 'CO₂ com uso da terra por kWh (kg)',
  co2_com_uso_terra_crescimento_mi_t       DOUBLE  COMMENT 'Variação anual do CO₂ com uso da terra (milhões de t)',
  co2_com_uso_terra_crescimento_pct        DOUBLE  COMMENT 'Variação anual do CO₂ com uso da terra (%)',
  co2_com_uso_terra_acumulado_mi_t         DOUBLE  COMMENT 'CO₂ com uso da terra acumulado (milhões de t)',
  co2_uso_terra_mi_t                       DOUBLE  COMMENT 'CO₂ da mudança no uso da terra, ex.: desmatamento (milhões de t)',
  co2_uso_terra_por_pessoa_t               DOUBLE  COMMENT 'CO₂ do uso da terra por pessoa (t)',
  co2_uso_terra_acumulado_mi_t             DOUBLE  COMMENT 'CO₂ do uso da terra acumulado (milhões de t)',
  co2_carvao_mi_t                          DOUBLE  COMMENT 'CO₂ da queima de carvão (milhões de t)',
  co2_carvao_por_pessoa_t                  DOUBLE  COMMENT 'CO₂ do carvão por pessoa (t)',
  co2_carvao_acumulado_mi_t                DOUBLE  COMMENT 'CO₂ do carvão acumulado (milhões de t)',
  co2_petroleo_mi_t                        DOUBLE  COMMENT 'CO₂ da queima de petróleo (milhões de t)',
  co2_petroleo_por_pessoa_t                DOUBLE  COMMENT 'CO₂ do petróleo por pessoa (t)',
  co2_petroleo_acumulado_mi_t              DOUBLE  COMMENT 'CO₂ do petróleo acumulado (milhões de t)',
  co2_gas_mi_t                             DOUBLE  COMMENT 'CO₂ da queima de gás (milhões de t)',
  co2_gas_por_pessoa_t                     DOUBLE  COMMENT 'CO₂ do gás por pessoa (t)',
  co2_gas_acumulado_mi_t                   DOUBLE  COMMENT 'CO₂ do gás acumulado (milhões de t)',
  co2_cimento_mi_t                         DOUBLE  COMMENT 'CO₂ da produção de cimento (milhões de t)',
  co2_cimento_por_pessoa_t                 DOUBLE  COMMENT 'CO₂ do cimento por pessoa (t)',
  co2_cimento_acumulado_mi_t               DOUBLE  COMMENT 'CO₂ do cimento acumulado (milhões de t)',
  co2_queima_gas_mi_t                      DOUBLE  COMMENT 'CO₂ da queima de gás em tocha, flaring (milhões de t)',
  co2_queima_gas_por_pessoa_t              DOUBLE  COMMENT 'CO₂ da queima em tocha por pessoa (t)',
  co2_queima_gas_acumulado_mi_t            DOUBLE  COMMENT 'CO₂ da queima em tocha acumulado (milhões de t)',
  co2_outras_industrias_mi_t               DOUBLE  COMMENT 'CO₂ de outras fontes industriais (milhões de t)',
  co2_outros_por_pessoa_t                  DOUBLE  COMMENT 'CO₂ de outras fontes por pessoa (t)',
  co2_outros_acumulado_mi_t                DOUBLE  COMMENT 'CO₂ de outras fontes acumulado (milhões de t)',
  co2_consumo_mi_t                         DOUBLE  COMMENT 'CO₂ pelo consumo (ajustado por comércio) (milhões de t)',
  co2_consumo_por_pessoa_t                 DOUBLE  COMMENT 'CO₂ pelo consumo por pessoa (t)',
  co2_consumo_por_pib_kg_usd               DOUBLE  COMMENT 'CO₂ pelo consumo por dólar de PIB (kg)',
  co2_comercio_mi_t                        DOUBLE  COMMENT 'CO₂ embutido no comércio exterior: importado − exportado (milhões de t)',
  co2_comercio_pct                         DOUBLE  COMMENT 'CO₂ do comércio em % das emissões de produção',
  pct_mundo_co2                            DOUBLE  COMMENT '% do CO₂ mundial no ano',
  pct_mundo_co2_acumulado                  DOUBLE  COMMENT '% do CO₂ mundial acumulado',
  pct_mundo_co2_com_uso_terra              DOUBLE  COMMENT '% do CO₂ mundial com uso da terra',
  pct_mundo_co2_com_uso_terra_acumulado    DOUBLE  COMMENT '% do CO₂ mundial com uso da terra acumulado',
  pct_mundo_co2_uso_terra                  DOUBLE  COMMENT '% do CO₂ mundial do uso da terra',
  pct_mundo_co2_uso_terra_acumulado        DOUBLE  COMMENT '% do CO₂ mundial do uso da terra acumulado',
  pct_mundo_co2_carvao                     DOUBLE  COMMENT '% do CO₂ mundial do carvão',
  pct_mundo_co2_carvao_acumulado           DOUBLE  COMMENT '% do CO₂ mundial do carvão acumulado',
  pct_mundo_co2_petroleo                   DOUBLE  COMMENT '% do CO₂ mundial do petróleo',
  pct_mundo_co2_petroleo_acumulado         DOUBLE  COMMENT '% do CO₂ mundial do petróleo acumulado',
  pct_mundo_co2_gas                        DOUBLE  COMMENT '% do CO₂ mundial do gás',
  pct_mundo_co2_gas_acumulado              DOUBLE  COMMENT '% do CO₂ mundial do gás acumulado',
  pct_mundo_co2_cimento                    DOUBLE  COMMENT '% do CO₂ mundial do cimento',
  pct_mundo_co2_cimento_acumulado          DOUBLE  COMMENT '% do CO₂ mundial do cimento acumulado',
  pct_mundo_co2_queima_gas                 DOUBLE  COMMENT '% do CO₂ mundial da queima em tocha',
  pct_mundo_co2_queima_gas_acumulado       DOUBLE  COMMENT '% do CO₂ mundial da queima em tocha acumulado',
  pct_mundo_co2_outros                     DOUBLE  COMMENT '% do CO₂ mundial de outras fontes',
  pct_mundo_co2_outros_acumulado           DOUBLE  COMMENT '% do CO₂ mundial de outras fontes acumulado',
  gee_total_mi_t_co2eq                     DOUBLE  COMMENT 'Gases de efeito estufa totais (milhões de t de CO₂ equivalente)',
  gee_total_sem_uso_terra_mi_t_co2eq       DOUBLE  COMMENT 'Gases de efeito estufa sem uso da terra e florestas (milhões de t CO₂eq)',
  gee_por_pessoa_t_co2eq                   DOUBLE  COMMENT 'Gases de efeito estufa por pessoa (t CO₂eq)',
  gee_sem_uso_terra_por_pessoa_t_co2eq     DOUBLE  COMMENT 'Gases de efeito estufa sem uso da terra por pessoa (t CO₂eq)',
  metano_mi_t_co2eq                        DOUBLE  COMMENT 'Metano (milhões de t CO₂eq)',
  metano_por_pessoa_t_co2eq                DOUBLE  COMMENT 'Metano por pessoa (t CO₂eq)',
  oxido_nitroso_mi_t_co2eq                 DOUBLE  COMMENT 'Óxido nitroso (milhões de t CO₂eq)',
  oxido_nitroso_por_pessoa_t_co2eq         DOUBLE  COMMENT 'Óxido nitroso por pessoa (t CO₂eq)',
  aquecimento_gee_c                        DOUBLE  COMMENT 'Aquecimento global causado pelos gases de efeito estufa do país (°C)',
  aquecimento_co2_c                        DOUBLE  COMMENT 'Aquecimento causado pelo CO₂ do país (°C)',
  aquecimento_metano_c                     DOUBLE  COMMENT 'Aquecimento causado pelo metano do país (°C)',
  aquecimento_oxido_nitroso_c              DOUBLE  COMMENT 'Aquecimento causado pelo óxido nitroso do país (°C)',
  pct_mundo_aquecimento_gee                DOUBLE  COMMENT '% do aquecimento global causado pelo país',
  fonte                                    STRING    COMMENT 'Origem do dado',
  data_carga_bronze                        TIMESTAMP COMMENT 'Carga da bronze de onde a linha veio',
  data_atualizacao                         TIMESTAMP COMMENT 'Quando a linha foi gravada na prata'
)
COMMENT 'Prata · Our World in Data: emissões de CO₂ e gases de efeito estufa, energia, PIB e população por país e ano (todas as colunas da fonte, traduzidas). Retenção de 3 meses.'
CLUSTER BY (codigo_iso3, ano)
TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 90 days', 'delta.deletedFileRetentionDuration' = 'interval 90 days');

MERGE INTO workspace.ftr_silver_ft__privad.silver_emissoes_paises AS t
USING (
  SELECT
    NULLIF(TRIM(country), '')                                    AS pais,
    TRY_CAST(year AS INT)                                        AS ano,
    NULLIF(TRIM(iso_code), '')                                   AS codigo_iso3,
    NULLIF(TRIM(iso_code), '') IS NULL OR iso_code LIKE 'OWID%'  AS eh_agregado,
    CAST(TRY_CAST(population AS DOUBLE) AS BIGINT)               AS populacao,
    TRY_CAST(gdp AS DOUBLE)                                      AS pib_dolar_internacional,
    TRY_CAST(primary_energy_consumption AS DOUBLE)               AS consumo_energia_primaria_twh,
    TRY_CAST(energy_per_capita AS DOUBLE)                        AS energia_por_pessoa_kwh,
    TRY_CAST(energy_per_gdp AS DOUBLE)                           AS energia_por_pib_kwh_usd,
    TRY_CAST(co2 AS DOUBLE)                                      AS co2_mi_t,
    TRY_CAST(co2_per_capita AS DOUBLE)                           AS co2_por_pessoa_t,
    TRY_CAST(co2_per_gdp AS DOUBLE)                              AS co2_por_pib_kg_usd,
    TRY_CAST(co2_per_unit_energy AS DOUBLE)                      AS co2_por_energia_kg_kwh,
    TRY_CAST(co2_growth_abs AS DOUBLE)                           AS co2_crescimento_mi_t,
    TRY_CAST(co2_growth_prct AS DOUBLE)                          AS co2_crescimento_pct,
    TRY_CAST(cumulative_co2 AS DOUBLE)                           AS co2_acumulado_mi_t,
    TRY_CAST(co2_including_luc AS DOUBLE)                        AS co2_com_uso_terra_mi_t,
    TRY_CAST(co2_including_luc_per_capita AS DOUBLE)             AS co2_com_uso_terra_por_pessoa_t,
    TRY_CAST(co2_including_luc_per_gdp AS DOUBLE)                AS co2_com_uso_terra_por_pib_kg_usd,
    TRY_CAST(co2_including_luc_per_unit_energy AS DOUBLE)        AS co2_com_uso_terra_por_energia_kg_kwh,
    TRY_CAST(co2_including_luc_growth_abs AS DOUBLE)             AS co2_com_uso_terra_crescimento_mi_t,
    TRY_CAST(co2_including_luc_growth_prct AS DOUBLE)            AS co2_com_uso_terra_crescimento_pct,
    TRY_CAST(cumulative_co2_including_luc AS DOUBLE)             AS co2_com_uso_terra_acumulado_mi_t,
    TRY_CAST(land_use_change_co2 AS DOUBLE)                      AS co2_uso_terra_mi_t,
    TRY_CAST(land_use_change_co2_per_capita AS DOUBLE)           AS co2_uso_terra_por_pessoa_t,
    TRY_CAST(cumulative_luc_co2 AS DOUBLE)                       AS co2_uso_terra_acumulado_mi_t,
    TRY_CAST(coal_co2 AS DOUBLE)                                 AS co2_carvao_mi_t,
    TRY_CAST(coal_co2_per_capita AS DOUBLE)                      AS co2_carvao_por_pessoa_t,
    TRY_CAST(cumulative_coal_co2 AS DOUBLE)                      AS co2_carvao_acumulado_mi_t,
    TRY_CAST(oil_co2 AS DOUBLE)                                  AS co2_petroleo_mi_t,
    TRY_CAST(oil_co2_per_capita AS DOUBLE)                       AS co2_petroleo_por_pessoa_t,
    TRY_CAST(cumulative_oil_co2 AS DOUBLE)                       AS co2_petroleo_acumulado_mi_t,
    TRY_CAST(gas_co2 AS DOUBLE)                                  AS co2_gas_mi_t,
    TRY_CAST(gas_co2_per_capita AS DOUBLE)                       AS co2_gas_por_pessoa_t,
    TRY_CAST(cumulative_gas_co2 AS DOUBLE)                       AS co2_gas_acumulado_mi_t,
    TRY_CAST(cement_co2 AS DOUBLE)                               AS co2_cimento_mi_t,
    TRY_CAST(cement_co2_per_capita AS DOUBLE)                    AS co2_cimento_por_pessoa_t,
    TRY_CAST(cumulative_cement_co2 AS DOUBLE)                    AS co2_cimento_acumulado_mi_t,
    TRY_CAST(flaring_co2 AS DOUBLE)                              AS co2_queima_gas_mi_t,
    TRY_CAST(flaring_co2_per_capita AS DOUBLE)                   AS co2_queima_gas_por_pessoa_t,
    TRY_CAST(cumulative_flaring_co2 AS DOUBLE)                   AS co2_queima_gas_acumulado_mi_t,
    TRY_CAST(other_industry_co2 AS DOUBLE)                       AS co2_outras_industrias_mi_t,
    TRY_CAST(other_co2_per_capita AS DOUBLE)                     AS co2_outros_por_pessoa_t,
    TRY_CAST(cumulative_other_co2 AS DOUBLE)                     AS co2_outros_acumulado_mi_t,
    TRY_CAST(consumption_co2 AS DOUBLE)                          AS co2_consumo_mi_t,
    TRY_CAST(consumption_co2_per_capita AS DOUBLE)               AS co2_consumo_por_pessoa_t,
    TRY_CAST(consumption_co2_per_gdp AS DOUBLE)                  AS co2_consumo_por_pib_kg_usd,
    TRY_CAST(trade_co2 AS DOUBLE)                                AS co2_comercio_mi_t,
    TRY_CAST(trade_co2_share AS DOUBLE)                          AS co2_comercio_pct,
    TRY_CAST(share_global_co2 AS DOUBLE)                         AS pct_mundo_co2,
    TRY_CAST(share_global_cumulative_co2 AS DOUBLE)              AS pct_mundo_co2_acumulado,
    TRY_CAST(share_global_co2_including_luc AS DOUBLE)           AS pct_mundo_co2_com_uso_terra,
    TRY_CAST(share_global_cumulative_co2_including_luc AS DOUBLE) AS pct_mundo_co2_com_uso_terra_acumulado,
    TRY_CAST(share_global_luc_co2 AS DOUBLE)                     AS pct_mundo_co2_uso_terra,
    TRY_CAST(share_global_cumulative_luc_co2 AS DOUBLE)          AS pct_mundo_co2_uso_terra_acumulado,
    TRY_CAST(share_global_coal_co2 AS DOUBLE)                    AS pct_mundo_co2_carvao,
    TRY_CAST(share_global_cumulative_coal_co2 AS DOUBLE)         AS pct_mundo_co2_carvao_acumulado,
    TRY_CAST(share_global_oil_co2 AS DOUBLE)                     AS pct_mundo_co2_petroleo,
    TRY_CAST(share_global_cumulative_oil_co2 AS DOUBLE)          AS pct_mundo_co2_petroleo_acumulado,
    TRY_CAST(share_global_gas_co2 AS DOUBLE)                     AS pct_mundo_co2_gas,
    TRY_CAST(share_global_cumulative_gas_co2 AS DOUBLE)          AS pct_mundo_co2_gas_acumulado,
    TRY_CAST(share_global_cement_co2 AS DOUBLE)                  AS pct_mundo_co2_cimento,
    TRY_CAST(share_global_cumulative_cement_co2 AS DOUBLE)       AS pct_mundo_co2_cimento_acumulado,
    TRY_CAST(share_global_flaring_co2 AS DOUBLE)                 AS pct_mundo_co2_queima_gas,
    TRY_CAST(share_global_cumulative_flaring_co2 AS DOUBLE)      AS pct_mundo_co2_queima_gas_acumulado,
    TRY_CAST(share_global_other_co2 AS DOUBLE)                   AS pct_mundo_co2_outros,
    TRY_CAST(share_global_cumulative_other_co2 AS DOUBLE)        AS pct_mundo_co2_outros_acumulado,
    TRY_CAST(total_ghg AS DOUBLE)                                AS gee_total_mi_t_co2eq,
    TRY_CAST(total_ghg_excluding_lucf AS DOUBLE)                 AS gee_total_sem_uso_terra_mi_t_co2eq,
    TRY_CAST(ghg_per_capita AS DOUBLE)                           AS gee_por_pessoa_t_co2eq,
    TRY_CAST(ghg_excluding_lucf_per_capita AS DOUBLE)            AS gee_sem_uso_terra_por_pessoa_t_co2eq,
    TRY_CAST(methane AS DOUBLE)                                  AS metano_mi_t_co2eq,
    TRY_CAST(methane_per_capita AS DOUBLE)                       AS metano_por_pessoa_t_co2eq,
    TRY_CAST(nitrous_oxide AS DOUBLE)                            AS oxido_nitroso_mi_t_co2eq,
    TRY_CAST(nitrous_oxide_per_capita AS DOUBLE)                 AS oxido_nitroso_por_pessoa_t_co2eq,
    TRY_CAST(temperature_change_from_ghg AS DOUBLE)              AS aquecimento_gee_c,
    TRY_CAST(temperature_change_from_co2 AS DOUBLE)              AS aquecimento_co2_c,
    TRY_CAST(temperature_change_from_ch4 AS DOUBLE)              AS aquecimento_metano_c,
    TRY_CAST(temperature_change_from_n2o AS DOUBLE)              AS aquecimento_oxido_nitroso_c,
    TRY_CAST(share_of_temperature_change_from_ghg AS DOUBLE)     AS pct_mundo_aquecimento_gee,
    _fonte                                                       AS fonte,
    _data_carga                                                  AS data_carga_bronze,
    current_timestamp()                                          AS data_atualizacao
  FROM workspace.ftr_bronze_api_mundo.bronze_owid_co2
  WHERE _data_carga = (SELECT MAX(_data_carga) FROM workspace.ftr_bronze_api_mundo.bronze_owid_co2)
    AND _data_carga > (SELECT COALESCE(MAX(data_carga_bronze), TIMESTAMP'1900-01-01') FROM workspace.ftr_silver_ft__privad.silver_emissoes_paises)
    AND TRY_CAST(year AS INT) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY country, year ORDER BY _data_carga DESC) = 1
) AS s
ON t.pais = s.pais AND t.ano = s.ano
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

DELETE FROM workspace.ftr_silver_ft__privad.silver_emissoes_paises
WHERE data_carga_bronze < add_months(current_timestamp(), -3);

-- COMMAND ----------

SELECT 'silver_temperatura_global' AS tabela, COUNT(*) AS linhas, MAX(data_carga_bronze) AS ultima_carga FROM workspace.ftr_silver_ft__privad.silver_temperatura_global
UNION ALL SELECT 'silver_co2_atmosfera', COUNT(*), MAX(data_carga_bronze) FROM workspace.ftr_silver_ft__privad.silver_co2_atmosfera
UNION ALL SELECT 'silver_emissoes_paises', COUNT(*), MAX(data_carga_bronze) FROM workspace.ftr_silver_ft__privad.silver_emissoes_paises
