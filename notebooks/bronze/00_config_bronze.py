# Databricks notebook source
# MAGIC %md
# MAGIC # Camada bronze · configuração
# MAGIC
# MAGIC Cria o schema `workspace.ftr_bronze_api_mundo` e define o padrão usado por todos os notebooks bronze:
# MAGIC
# MAGIC * **Conexão com as APIs em Python**: função `chamar_api` (com nova tentativa se a API falhar).
# MAGIC * **Preparação**: `preparar_bronze` guarda **todas as colunas** que a fonte entrega, como texto (bronze = dado bruto),
# MAGIC   e acrescenta `_fonte` e `_data_carga`. O resultado vira uma view temporária.
# MAGIC * **Gravação em SQL**: cada notebook grava a view na tabela com `INSERT INTO ... BY NAME` e apaga as cargas com mais de **15 dias**.
# MAGIC   As tabelas também guardam o histórico de versões (time travel) por 15 dias.
# MAGIC
# MAGIC Os outros notebooks rodam este com `%run ./00_config_bronze`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.ftr_bronze_api_mundo
# MAGIC COMMENT 'Camada bronze: dados brutos das APIs públicas (clima, floresta, PIB, CO2, temperatura, gelo). Retenção de 15 dias.'

# COMMAND ----------

import io
import re
import time
from datetime import datetime, timezone

import pandas as pd
import requests
from pyspark.sql import functions as F

SCHEMA = "workspace.ftr_bronze_api_mundo"
RETENCAO_DIAS = 15
DATA_CARGA = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")   # mesma data para todas as tabelas desta execução


def chamar_api(url, params=None, tentativas=3, timeout=120):
    """Faz o GET na API e devolve a resposta. Tenta de novo (3x) se der erro de rede ou 5xx."""
    for n in range(1, tentativas + 1):
        try:
            r = requests.get(url, params=params, timeout=timeout,
                             headers={"User-Agent": "planeta-em-dados/1.0 (portfolio)"})
            if r.status_code >= 500:
                raise requests.HTTPError(f"{r.status_code} {r.reason}", response=r)
            r.raise_for_status()
            return r
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            if n == tentativas or (isinstance(e, requests.HTTPError) and e.response is not None and e.response.status_code < 500):
                raise
            print(f"Tentativa {n} falhou ({e}). Tentando de novo...")
            time.sleep(5 * n)


def ler_csv(url, **kwargs):
    """Baixa um CSV e devolve um pandas DataFrame com tudo como texto (bronze)."""
    r = chamar_api(url)
    return pd.read_csv(io.StringIO(r.text), dtype=str, keep_default_na=False, na_values=[""], **kwargs)


def _nome_coluna(c):
    """Deixa o nome da coluna válido para o Delta (sem espaço, hífen, ponto...)."""
    c = re.sub(r"[^0-9a-zA-Z]+", "_", str(c).strip()).strip("_").lower()
    if not c:
        c = "coluna"
    return f"c_{c}" if c[0].isdigit() else c


def preparar_bronze(df, view, fonte):
    """Recebe um pandas ou Spark DataFrame com TODAS as colunas da fonte e registra a view temporária `view`.

    Todas as colunas viram texto (STRING). Acrescenta:
      _fonte       -> URL / origem do dado
      _data_carga  -> quando esta execução rodou (UTC)
    """
    # no serverless o Spark DataFrame é do Spark Connect (outra classe), por isso o teste é "é pandas?"
    if not isinstance(df, pd.DataFrame):
        sdf = df
    else:
        pdf = df.copy()
        pdf = pdf.astype(object).where(pd.notna(pdf), None)
        pdf = pdf.apply(lambda col: col.map(lambda v: None if v is None else str(v)))
        colunas = [str(c) for c in pdf.columns]
        esquema = ", ".join(f"`{c.replace('`', '')}` string" for c in colunas)
        sdf = spark.createDataFrame(pdf.values.tolist(), esquema)

    # nomes válidos e sem repetição
    vistos, novos = {}, []
    for c in sdf.columns:
        n = _nome_coluna(c)
        vistos[n] = vistos.get(n, 0) + 1
        novos.append(n if vistos[n] == 1 else f"{n}_{vistos[n]}")
    sdf = sdf.toDF(*novos)

    sdf = sdf.select([F.col(f"`{c}`").cast("string").alias(c) for c in sdf.columns])
    sdf = (sdf.withColumn("_fonte", F.lit(fonte))
              .withColumn("_data_carga", F.to_timestamp(F.lit(DATA_CARGA))))
    sdf.createOrReplaceTempView(view)
    print(f"{view}: {sdf.count():,} linhas, {len(sdf.columns)} colunas")
    return sdf

print(f"Schema: {SCHEMA} · carga de {DATA_CARGA} UTC · retenção de {RETENCAO_DIAS} dias")
