# Databricks notebook source
# Dashboard de clima (Open-Meteo -> GitHub Pages)
# Antes de rodar:
#   1. Crie o escopo de secrets e guarde o token do GitHub:
#      databricks secrets create-scope portfolio
#      databricks secrets put-secret portfolio github_token
#   2. Troque GITHUB_REPO pelo seu "usuario/repositorio".

import base64
import json
from datetime import datetime, timezone

import requests

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/clima.json"            # onde o JSON vai ficar no repositório
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")

CIDADES = {
    "São Paulo": (-23.55, -46.63),
    "Rio de Janeiro": (-22.91, -43.17),
    "Curitiba": (-25.43, -49.27),
    "Belo Horizonte": (-19.92, -43.94),
    "Porto Alegre": (-30.03, -51.23),
    "Salvador": (-12.97, -38.51),
}

# 1. Buscar dados na Open-Meteo (gratuita, sem chave)
def buscar_clima(lat, lon):
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation",
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum",
        "past_days": 7,
        "forecast_days": 7,
        "timezone": "America/Sao_Paulo",
    }
    r = requests.get(url, params=params, timeout=30)
    r.raise_for_status()
    return r.json()

resultado = {"atualizado_em": datetime.now(timezone.utc).isoformat(), "cidades": []}

for nome, (lat, lon) in CIDADES.items():
    d = buscar_clima(lat, lon)
    resultado["cidades"].append({
        "nome": nome,
        "atual": d["current"],
        "diario": d["daily"],
    })

# 2. (Opcional) salvar no Delta para mostrar a parte de engenharia
linhas = []
for c in resultado["cidades"]:
    dia = c["diario"]
    for i, data in enumerate(dia["time"]):
        linhas.append((c["nome"], data, dia["temperature_2m_max"][i],
                       dia["temperature_2m_min"][i], dia["precipitation_sum"][i]))

df = spark.createDataFrame(linhas, "cidade string, data string, temp_max double, temp_min double, chuva_mm double")
df.write.mode("overwrite").saveAsTable("clima_diario")
display(df)

# 3. Enviar o JSON para o GitHub (o GitHub Pages lê esse arquivo)
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}

atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None

conteudo = base64.b64encode(json.dumps(resultado, ensure_ascii=False, indent=2).encode()).decode()
corpo = {"message": f"Atualiza clima {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha

resp = requests.put(api, headers=headers, json=corpo, timeout=30)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
