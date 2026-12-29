# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · NASA GISTEMP em grade (mapa de temperatura)
# MAGIC Fonte: NASA GISTEMP v4, grade de 2° x 2°, mensal, terra + oceano (GHCNv4 + ERSSTv5). Pública, gratuita e sem chave.
# MAGIC Cada célula = diferença de temperatura (°C) para a média 1951-1980.
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `bronze_nasa_gistemp_grade` | 1 linha por mês e célula com dado: `time`, `lat`, `lon`, `tempanomaly`, desde 1950 |
# MAGIC
# MAGIC **Volume:** cerca de 10 milhões de linhas por carga. Com retenção de 15 dias, rode este notebook **1 vez por semana**
# MAGIC (a NASA atualiza a grade 1 vez por mês) para a tabela ficar com no máximo 3 cargas.

# COMMAND ----------

# MAGIC %pip install xarray netCDF4 "numpy<2" --quiet

# COMMAND ----------

# "numpy<2" evita que o pip troque o numpy que o Databricks já carregou; o restart faz o Python ler os pacotes novos
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com a fonte (Python): baixa o NetCDF compactado e abre com xarray
import gzip
import tempfile

import xarray as xr

URL = "https://data.giss.nasa.gov/pub/gistemp/gistemp1200_GHCNv4_ERSSTv5.nc.gz"
ANO_INICIAL = 1950

r = chamar_api(URL, timeout=600)
with tempfile.NamedTemporaryFile(suffix=".nc", delete=False) as f:
    f.write(gzip.decompress(r.content))
    caminho = f.name

ds = xr.open_dataset(caminho)
print(ds)

grade = (ds["tempanomaly"].sel(time=slice(f"{ANO_INICIAL}-01-01", None))
         .to_dataframe().reset_index()
         .dropna(subset=["tempanomaly"]))

# Spark direto do pandas numérico (mais leve que converter 10 mi de linhas para texto no pandas);
# o preparar_bronze converte tudo para texto já no Spark.
preparar_bronze(spark.createDataFrame(grade), "vw_nasa_grade", URL)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade
# MAGIC COMMENT 'Bronze · NASA GISTEMP v4 em grade 2°: anomalia mensal da temperatura (°C vs 1951-1980) por célula, desde 1950. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_nasa_grade WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade BY NAME
# MAGIC SELECT * FROM vw_nasa_grade;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _data_carga, COUNT(*) AS linhas, MIN(time) AS de, MAX(time) AS ate
# MAGIC FROM workspace.ftr_bronze_api_mundo.bronze_nasa_gistemp_grade
# MAGIC GROUP BY ALL ORDER BY _data_carga DESC
