# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Banco Mundial (países, floresta e PIB)
# MAGIC Fonte: API do Banco Mundial v2 (gratuita, sem chave).
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `bronze_banco_mundial_paises` | lista completa de países e agregados, com região, renda, capital e coordenadas |
# MAGIC | `bronze_banco_mundial_indicadores` | valores por país e ano, desde 1960, de: |
# MAGIC
# MAGIC * `AG.LND.FRST.K2` área de floresta (km²), FAO
# MAGIC * `AG.LND.FRST.ZS` área de floresta (% do território), FAO
# MAGIC * `NY.GDP.MKTP.CD` PIB (US$ correntes)

# COMMAND ----------

# MAGIC %run ./00_config_bronze

# COMMAND ----------

# 1. Conexão com a API (Python)
BASE = "https://api.worldbank.org/v2"
INDICADORES = ["AG.LND.FRST.K2", "AG.LND.FRST.ZS", "NY.GDP.MKTP.CD"]
ANO_FINAL = datetime.now().year

def buscar_tudo(url, params):
    """A API é paginada: busca todas as páginas e devolve a lista de registros."""
    registros, pagina = [], 1
    while True:
        meta, dados = chamar_api(url, params={**params, "format": "json", "page": pagina}).json()
        registros += dados or []
        if pagina >= int(meta["pages"]):
            return registros
        pagina += 1

paises = pd.json_normalize(buscar_tudo(f"{BASE}/country", {"per_page": 500}), sep="_")

indicadores = []
for cod in INDICADORES:
    regs = buscar_tudo(f"{BASE}/country/all/indicator/{cod}", {"per_page": 20000, "date": f"1960:{ANO_FINAL}"})
    indicadores.append(pd.json_normalize(regs, sep="_"))
    print(f"{cod}: {len(regs):,} registros")

preparar_bronze(paises, "vw_bm_paises", f"{BASE}/country")
preparar_bronze(pd.concat(indicadores, ignore_index=True), "vw_bm_indicadores", f"{BASE}/country/all/indicator/{{{','.join(INDICADORES)}}}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gravação (SQL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_banco_mundial_paises
# MAGIC COMMENT 'Bronze · Banco Mundial: países e agregados (região, renda, capital, coordenadas). Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_bm_paises WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_banco_mundial_paises BY NAME
# MAGIC SELECT * FROM vw_bm_paises;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_paises
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores
# MAGIC COMMENT 'Bronze · Banco Mundial: floresta em km² e % (FAO) e PIB em US$, por país e ano desde 1960. Retenção de 15 dias.'
# MAGIC TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 15 days', 'delta.deletedFileRetentionDuration' = 'interval 15 days')
# MAGIC AS SELECT * FROM vw_bm_indicadores WHERE 1 = 0;
# MAGIC
# MAGIC INSERT INTO workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores BY NAME
# MAGIC SELECT * FROM vw_bm_indicadores;
# MAGIC
# MAGIC DELETE FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores
# MAGIC WHERE _data_carga < current_timestamp() - INTERVAL 15 DAYS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT indicator_id, _data_carga, COUNT(*) AS linhas, MIN(date) AS de, MAX(date) AS ate
# MAGIC FROM workspace.ftr_bronze_api_mundo.bronze_banco_mundial_indicadores
# MAGIC GROUP BY ALL ORDER BY _data_carga DESC, indicator_id
