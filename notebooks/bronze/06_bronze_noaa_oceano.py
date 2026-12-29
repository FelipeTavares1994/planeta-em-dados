# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Temperatura do oceano (NOAA)
# MAGIC Fonte: NOAA NCEI Climate at a Glance, série global do oceano, média de 12 meses terminando em dezembro (= ano).
# MAGIC Anomalia em °C vs média 1901-2000. API aberta, sem chave.
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `bronze_noaa_temperatura_oceano` | 1 linha por período: chave do período, todos os campos do valor + todos os campos de `description` |
# MAGIC
# MAGIC A planilha da Mata Atlântica (MapBiomas) não tem API e fica fora da bronze de APIs.

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com a API (Python)
ANO_ATUAL = datetime.now().year
URL = (f"https://www.ncei.noaa.gov/access/monitoring/climate-at-a-glance/global/time-series/"
       f"globe/tavg/ocean/12/12/1880-{ANO_ATUAL}/data.json")

resposta = chamar_api(URL).json()
descricao = {f"description_{k}": v for k, v in (resposta.get("description") or {}).items()}

linhas = []
for periodo, valor in resposta["data"].items():
    campos = valor if isinstance(valor, dict) else {"anomaly": valor}
    linhas.append({"periodo": periodo, **campos, **descricao})

preparar_bronze(pd.DataFrame(linhas), "vw_noaa_oceano", URL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano
# MAGIC COMMENT 'Bronze · NOAA Climate at a Glance: anomalia anual da temperatura do oceano global (°C vs 1901-2000) desde 1880. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_noaa_oceano WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano BY NAME
# MAGIC SELECT * FROM vw_noaa_oceano;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _data_carga, COUNT(*) AS anos, MIN(periodo) AS de, MAX(periodo) AS ate
# MAGIC FROM workspace.ftr_bronze_api_mundo.bronze_noaa_temperatura_oceano
# MAGIC GROUP BY ALL ORDER BY _data_carga DESC
