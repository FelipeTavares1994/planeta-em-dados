# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Gelo marinho (Antártica e Ártico)
# MAGIC Fonte: NSIDC Sea Ice Index v4 (G02135), pública, gratuita e sem chave.
# MAGIC Extensão diária do gelo marinho, desde 26/10/1978, em milhões de km².
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `bronze_nsidc_gelo_marinho_diario` | todas as colunas do arquivo diário (Year, Month, Day, Extent, Missing, Source Data) + `hemisferio` (`sul` = Antártica, `norte` = Ártico) |

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com a fonte (Python)
URLS = {
    "sul": "https://noaadata.apps.nsidc.org/NOAA/G02135/south/daily/data/S_seaice_extent_daily_v4.0.csv",
    "norte": "https://noaadata.apps.nsidc.org/NOAA/G02135/north/daily/data/N_seaice_extent_daily_v4.0.csv",
}

partes = []
for hemisferio, url in URLS.items():
    df = ler_csv(url, skiprows=[1], skipinitialspace=True)   # 2ª linha do arquivo = unidades
    df.columns = [c.strip() for c in df.columns]
    df.insert(0, "hemisferio", hemisferio)
    df["arquivo_origem"] = url
    partes.append(df)
    print(f"{hemisferio}: {len(df):,} dias")

preparar_bronze(pd.concat(partes, ignore_index=True), "vw_nsidc_gelo", "NSIDC Sea Ice Index v4 (G02135)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario
# MAGIC COMMENT 'Bronze · NSIDC Sea Ice Index v4: extensão diária do gelo marinho, hemisférios sul e norte, desde 1978. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_nsidc_gelo WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario BY NAME
# MAGIC SELECT * FROM vw_nsidc_gelo;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT hemisferio, _data_carga, COUNT(*) AS dias, MIN(year) AS de, MAX(year) AS ate
# MAGIC FROM workspace.ftr_bronze_api_mundo.bronze_nsidc_gelo_marinho_diario
# MAGIC GROUP BY ALL ORDER BY _data_carga DESC, hemisferio
