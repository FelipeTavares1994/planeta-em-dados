# Databricks notebook source
# Dashboard do gelo da Antártica (NSIDC -> GitHub Pages)
# Fonte: NSIDC Sea Ice Index v4 (NOAA/NSIDC), pública, gratuita e sem chave.
#   Extensão diária do gelo marinho em volta da Antártica, desde 26/10/1978, em milhões de km².
# Antes de rodar: mesmo secret dos outros notebooks (scope "portfolio", key "github_token")
# e troque GITHUB_REPO pelo seu "usuario/repositorio".

import base64
import io
import json
from datetime import datetime, timezone

import pandas as pd
import requests

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/antartica.json"
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")

URL_DIARIO = "https://noaadata.apps.nsidc.org/NOAA/G02135/south/daily/data/S_seaice_extent_daily_v4.0.csv"

# 1. Baixar a série diária (a 2ª linha do arquivo é só a unidade, por isso o skiprows)
r = requests.get(URL_DIARIO, timeout=120)
r.raise_for_status()
df = pd.read_csv(io.StringIO(r.text), skiprows=[1], skipinitialspace=True)
df.columns = [c.strip() for c in df.columns]
df = df.rename(columns={"Year": "ano", "Month": "mes", "Day": "dia", "Extent": "extensao_mkm2"})
df = df[["ano", "mes", "dia", "extensao_mkm2"]]
df["data"] = pd.to_datetime(df[["ano", "mes", "dia"]].rename(
    columns={"ano": "year", "mes": "month", "dia": "day"}))

# 2. Salvar no Delta
spark.createDataFrame(df).write.mode("overwrite").saveAsTable("gelo_antartica_diario")
spark.createDataFrame(df).createOrReplaceTempView("gelo")

# 3. Indicadores com SQL
# Anos completos só (1979 em diante; o ano atual entra marcado como parcial)
anual = spark.sql("""
    SELECT ano,
           ROUND(AVG(extensao_mkm2), 3) AS media_mkm2,
           ROUND(MIN(extensao_mkm2), 3) AS minimo_mkm2,
           ROUND(MAX(extensao_mkm2), 3) AS maximo_mkm2,
           COUNT(*) AS dias_com_dado
    FROM gelo
    WHERE ano >= 1979
    GROUP BY ano
    ORDER BY ano
""").toPandas()
anual["parcial"] = anual["ano"] == datetime.now().year

# Média de cada mês em 1981-2010 (referência oficial do NSIDC) x últimos 3 anos
mensal = spark.sql("""
    SELECT mes,
           ROUND(AVG(CASE WHEN ano BETWEEN 1981 AND 2010 THEN extensao_mkm2 END), 3) AS media_1981_2010
    FROM gelo GROUP BY mes ORDER BY mes
""").toPandas()

ultimos = (df[df["ano"] >= datetime.now().year - 2]
           .groupby(["ano", "mes"])["extensao_mkm2"].mean().round(3)
           .reset_index())

# Os 5 menores mínimos anuais já registrados
recordes = (anual[~anual["parcial"]]
            .sort_values("minimo_mkm2").head(5)[["ano", "minimo_mkm2"]])

display(anual)

resultado = {
    "atualizado_em": datetime.now(timezone.utc).isoformat(),
    "fonte": "NSIDC Sea Ice Index v4 (G02135) - hemisfério sul",
    "ultimo_dia": {
        "data": df["data"].max().strftime("%Y-%m-%d"),
        "extensao_mkm2": float(df.loc[df["data"].idxmax(), "extensao_mkm2"]),
    },
    "anual": anual.to_dict(orient="records"),
    "media_mensal_1981_2010": mensal.to_dict(orient="records"),
    "ultimos_anos_por_mes": ultimos.to_dict(orient="records"),
    "menores_minimos": recordes.to_dict(orient="records"),
}

# 4. Enviar o JSON para o GitHub
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}

atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None

conteudo = base64.b64encode(
    json.dumps(resultado, ensure_ascii=False, default=str).encode()
).decode()
corpo = {"message": f"Atualiza Antártica {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha

resp = requests.put(api, headers=headers, json=corpo, timeout=60)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
