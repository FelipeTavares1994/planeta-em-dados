# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Temperatura do planeta e CO₂
# MAGIC Fontes públicas, gratuitas e sem chave:
# MAGIC
# MAGIC | Tabela | Fonte | Conteúdo |
# MAGIC |---|---|---|
# MAGIC | `bronze_nasa_gistemp_global` | NASA GISTEMP v4 | anomalia da temperatura (°C vs 1951-1980), por mês, estação e ano, desde 1880 |
# MAGIC | `bronze_noaa_co2_mauna_loa` | NOAA GML | CO₂ médio anual na atmosfera (ppm) e incerteza, desde 1959 |
# MAGIC | `bronze_owid_co2` | Our World in Data | todas as colunas do dataset de CO₂ e gases de efeito estufa, por país e ano |

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com as APIs (Python)
URL_GISTEMP = "https://data.giss.nasa.gov/gistemp/tabledata_v4/GLB.Ts+dSST.csv"
URL_CO2 = "https://gml.noaa.gov/webdata/ccgg/trends/co2/co2_annmean_mlo.csv"
URL_OWID = "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv"

# A 1ª linha do CSV da NASA é só o título; "***" = sem dado (fica como está, é bronze)
preparar_bronze(ler_csv(URL_GISTEMP, skiprows=1), "vw_nasa_gistemp_global", URL_GISTEMP)
preparar_bronze(ler_csv(URL_CO2, comment="#"), "vw_noaa_co2", URL_CO2)
preparar_bronze(ler_csv(URL_OWID), "vw_owid_co2", URL_OWID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global
# MAGIC COMMENT 'Bronze · NASA GISTEMP v4: anomalia da temperatura global (°C vs 1951-1980) desde 1880. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_nasa_gistemp_global WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global BY NAME
# MAGIC SELECT * FROM vw_nasa_gistemp_global;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa
# MAGIC COMMENT 'Bronze · NOAA GML: CO2 médio anual em Mauna Loa (ppm) desde 1959. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_noaa_co2 WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa BY NAME
# MAGIC SELECT * FROM vw_noaa_co2;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_owid_co2
# MAGIC COMMENT 'Bronze · Our World in Data: emissões de CO2 e gases de efeito estufa por país e ano (todas as colunas). Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_owid_co2 WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_owid_co2 BY NAME
# MAGIC SELECT * FROM vw_owid_co2;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_owid_co2
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_nasa_gistemp_global' AS tabela, _data_carga, COUNT(*) AS linhas FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_global GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_noaa_co2_mauna_loa', _data_carga, COUNT(*) FROM workspace.ftr_bronze_api_mundo.bronze_noaa_co2_mauna_loa GROUP BY ALL
# MAGIC UNION ALL SELECT 'bronze_owid_co2', _data_carga, COUNT(*) FROM workspace.ftr_bronze_api_mundo.bronze_owid_co2 GROUP BY ALL
# MAGIC ORDER BY tabela, _data_carga DESC
