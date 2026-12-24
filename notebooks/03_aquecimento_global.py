# Databricks notebook source
# Dashboard de aquecimento global (NASA + NOAA + Our World in Data -> GitHub Pages)
# Fontes públicas, gratuitas e sem chave:
#   NASA GISTEMP  -> anomalia da temperatura média do planeta, ano a ano desde 1880
#   NOAA Mauna Loa -> CO2 na atmosfera (ppm), ano a ano desde 1959
#   Our World in Data -> emissões de CO2 por país, ano a ano
# Antes de rodar: mesmo secret dos outros notebooks (scope "portfolio", key "github_token")
# e troque GITHUB_REPO pelo seu "usuario/repositorio".

import base64
import io
import json
from datetime import datetime, timezone

import pandas as pd
import requests

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/aquecimento.json"
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")

def baixar_csv(url, **kwargs):
    r = requests.get(url, timeout=120)
    r.raise_for_status()
    return pd.read_csv(io.StringIO(r.text), **kwargs)

# 1. Temperatura do planeta (NASA). Anomalia em °C vs média 1951-1980
temp = baixar_csv(
    "https://data.giss.nasa.gov/gistemp/tabledata_v4/GLB.Ts+dSST.csv",
    skiprows=1, na_values="***",
)
temp = temp[["Year", "J-D"]].rename(columns={"Year": "ano", "J-D": "anomalia_c"}).dropna()

# 2. CO2 na atmosfera (NOAA)
co2 = baixar_csv(
    "https://gml.noaa.gov/webdata/ccgg/trends/co2/co2_annmean_mlo.csv",
    comment="#",
)
co2 = co2.rename(columns={"year": "ano", "mean": "co2_ppm"})[["ano", "co2_ppm"]]

# 3. Emissões por país (Our World in Data)
owid = baixar_csv(
    "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv",
    usecols=["country", "year", "iso_code", "co2", "co2_per_capita",
             "share_global_co2", "temperature_change_from_ghg"],
)
paises = owid[owid["iso_code"].notna() & (owid["year"] >= 1950)].rename(columns={
    "country": "pais", "year": "ano", "iso_code": "iso3",
    "co2": "co2_mi_ton", "co2_per_capita": "co2_por_pessoa_ton",
    "share_global_co2": "pct_do_mundo",
    "temperature_change_from_ghg": "contribuicao_aquecimento_c",
})

# Região de cada país (lista do Banco Mundial), pra filtrar por região no dashboard
r = requests.get("https://api.worldbank.org/v2/country",
                 params={"format": "json", "per_page": 400}, timeout=60)
r.raise_for_status()
regioes = {p["id"]: p["region"]["value"] for p in r.json()[1]
           if p["region"]["value"] != "Aggregates"}
paises["regiao"] = paises["iso3"].map(regioes)
paises = paises[paises["regiao"].notna()]   # tira agregados como "OWID_WRL"

# PIB de cada país em dólares (Banco Mundial, NY.GDP.MKTP.CD = PIB em US$ correntes)
r = requests.get("https://api.worldbank.org/v2/country/all/indicator/NY.GDP.MKTP.CD",
                 params={"format": "json", "per_page": 20000, "date": f"1960:{datetime.now().year}"}, timeout=60)
r.raise_for_status()
pib = pd.DataFrame([{"iso3": d["countryiso3code"], "ano": int(d["date"]), "pib_usd": d["value"]}
                    for d in r.json()[1] if d["value"] is not None and d["countryiso3code"]])
paises = paises.merge(pib, on=["iso3", "ano"], how="left")
# kg de CO2 para cada US$ 1 de PIB (quanto o país polui pra gerar riqueza)
paises["kg_co2_por_usd"] = (paises["co2_mi_ton"] * 1e9 / paises["pib_usd"]).round(3)

# 4. Salvar no Delta
spark.createDataFrame(temp).write.mode("overwrite").saveAsTable("temperatura_planeta")
spark.createDataFrame(co2).write.mode("overwrite").saveAsTable("co2_atmosfera")
spark.createDataFrame(paises).write.mode("overwrite").saveAsTable("emissoes_paises")

# 5. Indicadores
ultimo_ano = int(paises["ano"].max())
ranking = (paises[paises["ano"] == ultimo_ano]
           .sort_values("co2_mi_ton", ascending=False).head(15))

display(ranking)

resultado = {
    "atualizado_em": datetime.now(timezone.utc).isoformat(),
    "fontes": ["NASA GISTEMP v4", "NOAA Mauna Loa CO2", "Our World in Data CO2"],
    "temperatura": temp.to_dict(orient="records"),
    "co2_atmosfera": co2.to_dict(orient="records"),
    "ranking_emissores": ranking.to_dict(orient="records"),
    "ano_ranking": ultimo_ano,
    "serie_por_pais": paises.to_dict(orient="records"),
}

# 6. Enviar o JSON para o GitHub
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}

atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None

conteudo = base64.b64encode(
    json.dumps(resultado, ensure_ascii=False, default=str).replace("NaN", "null").encode()
).decode()
corpo = {"message": f"Atualiza aquecimento {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha

resp = requests.put(api, headers=headers, json=corpo, timeout=60)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
