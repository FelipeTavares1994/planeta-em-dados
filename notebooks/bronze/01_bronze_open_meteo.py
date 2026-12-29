# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Open-Meteo (clima de 6 capitais)
# MAGIC Fonte: https://api.open-meteo.com/v1/forecast (gratuita, sem chave). Condição atual + 7 dias passados + 7 de previsão.
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `bronze_open_meteo_atual` | 1 linha por cidade: todos os campos de topo da resposta + `current` + `current_units` |
# MAGIC | `bronze_open_meteo_diario` | 1 linha por cidade e dia: todos os campos de `daily` + metadados da resposta |

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com a API (Python)
URL = "https://api.open-meteo.com/v1/forecast"
CIDADES = {
    "São Paulo": (-23.55, -46.63),
    "Rio de Janeiro": (-22.91, -43.17),
    "Curitiba": (-25.43, -49.27),
    "Belo Horizonte": (-19.92, -43.94),
    "Porto Alegre": (-30.03, -51.23),
    "Salvador": (-12.97, -38.51),
}

atual, diario = [], []
for cidade, (lat, lon) in CIDADES.items():
    d = chamar_api(URL, params={
        "latitude": lat, "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "past_days": 7, "forecast_days": 7, "timezone": "America/Sao_Paulo",
    }).json()

    topo = {k: v for k, v in d.items() if k not in ("daily", "daily_units")}
    linha = pd.json_normalize(topo, sep="_")
    linha.insert(0, "cidade", cidade)
    atual.append(linha)

    dia = pd.DataFrame(d["daily"])
    for k, v in d.get("daily_units", {}).items():
        dia[f"unidade_{k}"] = v
    for k in ("latitude", "longitude", "elevation", "timezone", "timezone_abbreviation", "utc_offset_seconds", "generationtime_ms"):
        dia[k] = d.get(k)
    dia.insert(0, "cidade", cidade)
    diario.append(dia)

preparar_bronze(pd.concat(atual, ignore_index=True), "vw_open_meteo_atual", URL)
preparar_bronze(pd.concat(diario, ignore_index=True), "vw_open_meteo_diario", URL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual
# MAGIC COMMENT 'Bronze · Open-Meteo: condição atual de 6 capitais, resposta completa da API. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_open_meteo_atual WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual BY NAME
# MAGIC SELECT * FROM vw_open_meteo_atual;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario
# MAGIC COMMENT 'Bronze · Open-Meteo: máxima, mínima e chuva por dia (7 passados + 7 de previsão) de 6 capitais. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_open_meteo_diario WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario BY NAME
# MAGIC SELECT * FROM vw_open_meteo_diario;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_open_meteo_atual' AS tabela, _data_carga, COUNT(*) AS linhas FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_atual GROUP BY ALL
# MAGIC UNION ALL
# MAGIC SELECT 'bronze_open_meteo_diario', _data_carga, COUNT(*) FROM workspace.ftr_bronze_api_mundo.bronze_open_meteo_diario GROUP BY ALL
# MAGIC ORDER BY tabela, _data_carga DESC
