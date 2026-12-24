# Databricks notebook source
# Grade de temperatura do planeta para o mapa animado
# Fonte: NASA GISTEMP v4 em grade (2° x 2°, mensal, desde 1880). Pública, gratuita, sem chave.
#   Cada célula = diferença de temperatura (°C) para a média 1951-1980, em terra e no oceano.
# Gera data/mapa_temperatura.json: média de cada ano, numa grade de 4° x 4°, de 1950 em diante.
# Antes de rodar: mesmo secret dos outros notebooks e troque GITHUB_REPO.

# COMMAND ----------

# MAGIC %pip install xarray netCDF4 --quiet

# COMMAND ----------

import base64
import gzip
import json
import tempfile
from datetime import datetime, timezone

import numpy as np
import requests
import xarray as xr

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/mapa_temperatura.json"
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")
ANO_INICIAL = 1950
URL = "https://data.giss.nasa.gov/pub/gistemp/gistemp1200_GHCNv4_ERSSTv5.nc.gz"

# 1. Baixar e abrir o arquivo NetCDF
r = requests.get(URL, timeout=300)
r.raise_for_status()
with tempfile.NamedTemporaryFile(suffix=".nc", delete=False) as f:
    f.write(gzip.decompress(r.content))
    caminho = f.name
ds = xr.open_dataset(caminho)
anom = ds["tempanomaly"].sel(time=slice(f"{ANO_INICIAL}-01-01", None))

# 2. Média anual (só anos com pelo menos 10 meses de dado em cada célula)
meses = anom.notnull().groupby("time.year").sum()
anual = anom.groupby("time.year").mean().where(meses >= 10)
ano_atual = datetime.now().year
anual = anual.sel(year=[a for a in anual.year.values if a < ano_atual])   # tira o ano em andamento

# 3. Reduzir para 4° x 4° (fica leve pro site: 45 x 90 células por ano)
grade = anual.coarsen(lat=2, lon=2, boundary="trim").mean()
lats = [round(float(v), 1) for v in grade.lat.values]
lons = [round(float(v), 1) for v in grade.lon.values]

# 4. Guardar como décimos de grau inteiros (ex.: 1.23 °C -> 12), null onde não tem dado
anos = {}
for ano in grade.year.values:
    valores = grade.sel(year=ano).values.flatten()
    anos[str(int(ano))] = [None if np.isnan(v) else int(round(v * 10)) for v in valores]

# 5. Delta (formato longo, pra consultas em SQL)
linhas = [(int(a), lats[i // len(lons)], lons[i % len(lons)], v / 10)
          for a, vals in anos.items() for i, v in enumerate(vals) if v is not None]
spark.createDataFrame(linhas, "ano int, lat double, lon double, anomalia_c double") \
     .write.mode("overwrite").saveAsTable("temperatura_grade")
print(f"{len(anos)} anos, {len(lats)} x {len(lons)} células")

# 6. Enviar para o GitHub
resultado = {
    "atualizado_em": datetime.now(timezone.utc).isoformat(),
    "fonte": "NASA GISTEMP v4 (diferença para 1951-1980)",
    "escala": 0.1, "passo_graus": 4, "lats": lats, "lons": lons, "anos": anos,
}
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}
atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None
conteudo = base64.b64encode(json.dumps(resultado, separators=(",", ":")).encode()).decode()
corpo = {"message": f"Atualiza mapa de temperatura {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha
resp = requests.put(api, headers=headers, json=corpo, timeout=120)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
